"""Figure hooks in the GUI: candidates, the registry lookup, and the config edit.

Calling hooks is ``scidb.figure_hooks``; which hooks run is
``scifor.project.figure_hooks`` (the ``[[figure_hooks]]`` config). This
module adapts both to the GUI: it finds functions through the registry (so a
hook in the project's own code or a library resolves exactly as on the
canvas), lists what can be a hook, and writes the list back to scistack.toml.
``.claude/plan-plot-types-first-class.md`` (stage 6).
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger(__name__)


def lookup(name: str):
    """The function recorded as ``name``, from the registry."""
    from scistack_gui.project import registry

    return registry.lookup_function(name)


def hook_candidates() -> dict:
    """``{name: function}`` for every discovered function that can be a hook
    (``scidb.is_figure_hook``: first parameter ``fig``)."""
    from scidb import is_figure_hook

    from scistack_gui.project import registry

    return {
        name: fn for name, fn in dict(registry._functions).items() if is_figure_hook(fn, name)
    }


def resolved_hooks():
    """The project's hooks, each with its function (registry lookup)."""
    from scidb import resolve_figure_hooks as resolve_hooks

    return resolve_hooks(lookup=lookup)


def describe(db_path: Path | None = None) -> dict:
    """What the Figure hooks section shows: the project's list (each with its
    option controls and current values) and the candidates to add."""
    from scifor.project.figure_hooks import project_hooks
    from scistackplot import inspect_function, option_values

    entries = []
    for hook in project_hooks():
        fn = lookup(hook.function)
        entry = {"function": hook.function, "options": dict(hook.options), "problem": None}
        if fn is None:
            entry["problem"] = f"{hook.function} was not found in this project or its libraries."
        else:
            signature = inspect_function(fn, name=hook.function)
            values, notes = option_values(signature, hook.options)
            entry.update(
                {
                    "label": signature.label,
                    "description": signature.description,
                    "controls": [o.to_dict() for o in signature.options],
                    "option_values": values,
                    "notes": notes,
                }
            )
            from scidb import is_figure_hook

            if not is_figure_hook(fn, hook.function):
                entry["problem"] = f"{hook.function}'s first parameter is not 'fig'."
        entries.append(entry)
    candidates = sorted(hook_candidates())
    logger.info("[figure-hooks] describe: %d hook(s), %d candidate(s)", len(entries), len(candidates))
    return {"hooks": entries, "candidates": candidates}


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
