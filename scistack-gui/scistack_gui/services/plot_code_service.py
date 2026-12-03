"""New plot types and figure hooks, written from Plot Studio; the project's hook list.

* :func:`new_file` writes the starting template for a plot type
  (``scistackplot.template_source``) or a figure hook
  (``scidb.figure_hooks.template_source``) into one of the project's code
  folders or one of its libraries, then refreshes the registry so it is
  listed at once.
* :func:`figure_hooks` reads, or replaces, ``[[figure_hooks]]``
  (``scistack_gui.project.figure_hooks``).

The templates are their owners'; this module only chooses where the file
goes. ``.claude/plan-plot-types-first-class.md`` (stages 3 and 6).
"""

from __future__ import annotations

import logging
from pathlib import Path

from scistack_gui.stores import history

logger = logging.getLogger(__name__)

PLOT_TYPE = "plot_type"
HOOK = "hook"


def code_folders(db_path: Path) -> list[dict]:
    """Where a new file may go: the project's code folders (each ``modules``
    folder, or the folder of a ``modules`` file) and each of its own
    libraries' package folders (``src/<lib>/``), so a type written there
    travels with the library's ``.scimodule``."""
    from scifor.project.discovery import authored_library_dirs

    from scistack_gui.project.config import load_config

    config = load_config(None, db_path)
    root = Path(config.project_root)
    folders: list[dict] = []
    seen: set[str] = set()

    def add(path: Path, label: str, library: str | None) -> None:
        key = str(path.resolve())
        if key in seen or not path.is_dir():
            return
        seen.add(key)
        folders.append({"path": str(path), "label": label, "library": library})

    for name, folder in authored_library_dirs(root):
        add(folder / "src" / name, f"library {name}", name)
    for module in config.modules:
        folder = module if module.is_dir() else module.parent
        try:
            label = str(folder.relative_to(root)) or "project folder"
        except ValueError:
            label = str(folder)
        add(folder, label, None)
    if not folders:
        add(root, "project folder", None)
    logger.debug("[plot-code] code folders: %s", [f["label"] for f in folders])
    return folders


def new_file(db_path: Path, kind: str, name: str, folder: str) -> dict:
    """Write ``<folder>/<name>.py`` holding the template for ``kind`` and
    return ``{path, function, folders}``. Refused when the file exists or the
    folder is not one of :func:`code_folders` (a file outside them would never
    be discovered)."""
    from scidb import figure_hook_template as hook_template
    from scistackplot import template_source as plot_type_template

    if kind == PLOT_TYPE:
        source = plot_type_template(name)
    elif kind == HOOK:
        source = hook_template(name)
    else:
        raise ValueError(f"Unknown kind {kind!r}: expected {PLOT_TYPE!r} or {HOOK!r}.")
    folders = code_folders(db_path)
    target_folder = Path(folder)
    match = next(
        (f for f in folders if Path(f["path"]).resolve() == target_folder.resolve()), None
    )
    if match is None:
        raise ValueError(
            f"{folder} is not one of this project's code folders, so a file there would "
            f"not be found. Choose one of: {', '.join(f['label'] for f in folders)}."
        )
    path = target_folder / f"{name}.py"
    if path.exists():
        raise FileExistsError(f"{path} already exists; choose another name.")
    history.note_write(path)  # Ctrl Z removes the new file
    path.write_text(source, encoding="utf-8")
    logger.info("[plot-code] wrote a new %s %s at %s", kind, name, path)

    from scistack_gui.services.pipeline_service import refresh_module

    refreshed = refresh_module()
    if not refreshed.get("ok", True):
        logger.warning("[plot-code] refresh after writing %s: %s", path, refreshed.get("error"))
    function = f"{match['library']}.{name}" if match["library"] else name
    return {"path": str(path), "function": function, "folders": folders}


def figure_hooks(db_path: Path, hooks: list[dict] | None = None) -> dict:
    """The project's figure hooks (:func:`scistack_gui.project.figure_hooks.describe`),
    after replacing them with ``hooks`` when it is given, plus the folders a
    new hook may go in."""
    from scistack_gui.project import figure_hooks as project_hooks

    if hooks is None:
        result = project_hooks.describe(db_path)
    else:
        result = project_hooks.write(db_path, hooks)
    return {**result, "folders": code_folders(db_path)}
