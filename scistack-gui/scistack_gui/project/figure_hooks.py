"""Figure hooks in the GUI: candidates and the config edit.

Calling hooks is ``scidb.figure_hooks``; which hooks run is
``scifor.project.figure_hooks`` (the ``[[figure_hooks]]`` config). This
module adapts both to the GUI (which hands scidb its registry's lookup,
``registry.lookup_function``, once, for every reader): it lists what can be a hook, and writes the list back to scistack.toml.
``.claude/plan-plot-types-first-class.md`` (stage 6).
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger(__name__)


def hook_candidates() -> dict:
    """``{name: function}`` for every discovered function that can be a hook
    (``scidb.is_figure_hook``: first parameter ``fig``)."""
    from scidb import is_figure_hook

    from scistack_gui.project import registry

    return {
        name: fn for name, fn in dict(registry._functions).items() if is_figure_hook(fn, name)
    }


def before_candidates() -> list[str]:
    """Functions the panel offers as "before" hooks (``scidb.is_before_hook_candidate``)."""
    from scidb import is_before_hook_candidate

    from scistack_gui.project import registry

    return sorted(
        name for name, fn in dict(registry._functions).items() if is_before_hook_candidate(fn, name)
    )


def _controls(signature) -> list[dict]:
    """The hook's option controls. A parameter without a default (``font_dir``)
    is an option too, for a hook: shown as text, empty until it is set."""
    required = [
        {"name": p, "default": "", "control": "text", "choices": [], "nullable": False}
        for p in signature.parameters
        if p not in signature.optional and p not in ("fig", "context")
    ]
    return required + [o.to_dict() for o in signature.options]


def resolved_hooks():
    """The project's hooks, each with its function."""
    from scidb import resolve_figure_hooks as resolve_hooks

    return resolve_hooks()


def describe(db_path: Path | None = None) -> dict:
    """What the Figure hooks section shows: the project's list (each with its
    option controls and current values) and the candidates to add."""
    from scifor.project.figure_hooks import project_hooks
    from scistackplot import inspect_function, option_values

    from scistack_gui.project import registry

    entries = []
    for hook in project_hooks():
        fn = registry.lookup_function(hook.function)
        entry = {"function": hook.function, "options": dict(hook.options),
                 "when": hook.when, "problem": None}
        if fn is None:
            entry["problem"] = f"{hook.function} was not found in this project or its libraries."
        else:
            signature = inspect_function(fn, name=hook.function)
            stated = {o.name for o in signature.options} | set(signature.hidden_options)
            given = {k: v for k, v in hook.options.items() if k in signature.parameters and k not in stated}
            values, notes = option_values(
                signature, {k: v for k, v in hook.options.items() if k not in given}
            )
            entry.update(
                {
                    "label": signature.label,
                    "description": signature.description,
                    "controls": _controls(signature),
                    "option_values": {**given, **values},
                    "notes": notes,
                }
            )
            from scidb import FigureHookError
            from scidb import resolve_figure_hooks

            try:  # the rule and its message are scidb's
                resolve_figure_hooks([hook])
            except FigureHookError as exc:
                entry["problem"] = str(exc)
        entries.append(entry)
    candidates = sorted(hook_candidates())
    logger.info("[figure-hooks] describe: %d hook(s), %d candidate(s)", len(entries), len(candidates))
    return {"hooks": entries, "candidates": candidates, "before_candidates": before_candidates()}


def write(db_path: Path, hooks: list[dict]) -> dict:
    """Replace the project's ``[[figure_hooks]]`` with ``hooks`` (in order)
    and return :func:`describe`. Refused when the project has no config."""
    from scifor.project.figure_hooks import SECTION, clear_cache, with_hooks

    from scistack_gui.project.config import (
        _write_config,
        load_config_file,
        locate_config_at,
        resolve_project_root,
    )

    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(
            f"No scistack.toml at {project_root}. Figure hooks are a project setting; "
            f"create the project config first."
        )
    section = load_config_file(toml_path)
    normalized = with_hooks(hooks)
    if normalized:
        section = {**section, SECTION: normalized}
    else:
        section = {k: v for k, v in section.items() if k != SECTION}
    _write_config(toml_path, section)
    clear_cache()
    logger.info(
        "[figure-hooks] wrote %s: %s", toml_path, [h["function"] for h in normalized] or "none"
    )
    return describe(db_path)
