"""
PathInput/Sweep creation service — single source of truth for writing new
named ``scidb.PathInput``/``scidb.Sweep`` declarations to source.

Mirrors ``variable_service.create_variable``'s exact pattern: PathInput/
Sweep are source-scanned (see docs/claude/code-discovery-categories.md), so
"create from the GUI" means appending a real declaration to the configured
``variable_file`` and refreshing the registry — never writing to
layout.json.

The declaration text itself is rendered by ``scifor.project.source_edit``
(``render_path_input``/``render_parameter``), which owns the declaration
grammar, so creation and the eventual in-place editing can never drift
apart in what they write. There is no "update" counterpart here yet —
editing an existing PathInput/Sweep's value still means editing source and
hitting Refresh Code; see
``.claude/plan-gui-entity-editing-26-08-24.md`` Stage 5.

This is also what ``portability_service.import_pipeline_document`` calls to
materialize a bundled PathInput/Sweep the importer doesn't already have
locally (see docs/claude/code-discovery-categories.md's portability
section) — one code path serves both callers.
"""

from __future__ import annotations

import logging

from scistack_gui.services.target_file_service import (
    append_and_refresh as _append_and_refresh,
    validate_entity_name as _validate_name,
)

logger = logging.getLogger(__name__)


def create_path_input(
    name: str,
    template: str,
    root_folder: "str | None" = None,
    alternate_templates: "list[dict] | None" = None,
    aliases: "dict | None" = None,
    key_regex: "dict | None" = None,
) -> dict:
    """Append ``NAME = scidb.PathInput(...)`` (or, with ``alternate_templates``,
    ``NAME = scidb.EachOf(scidb.PathInput(...), scidb.PathInput(...), ...)``) to the
    configured ``variable_file`` and refresh the registry.

    ``alternate_templates`` is only ever populated by
    ``portability_service.import_pipeline_document`` materializing a
    bundled multi-template PathInput — the GUI's own create action never
    passes it (alternates are a source-code-only concept now, see
    docs/claude/code-discovery-categories.md).

    Returns ``{"ok": True, "name": name}`` on success, ``{"ok": False,
    "error": ...}`` on failure (invalid name, name collision, no configured
    target file, or a write/refresh failure).
    """
    from scistack_gui.project import registry

    err = _validate_name(name)
    if err:
        return {"ok": False, "error": err}
    err = key_regex_error(key_regex, alternate_templates)
    if err:
        return {"ok": False, "error": err}
    if name in registry.get_path_inputs_registry():
        return {"ok": False, "error": f"A PathInput named '{name}' already exists."}

    from scistack_gui.services.target_file_service import (
        get_or_create_target_file,
        is_toml_target,
        write_entity,
    )

    target_file, target_err = get_or_create_target_file()
    if target_file is None:
        return {"ok": False, "error": target_err}

    logger.info(
        "[path_input_service] create_path_input: name=%r template=%r root_folder=%r "
        "%d alternate(s) alias keys=%s target=%s",
        name,
        template,
        root_folder,
        len(alternate_templates or []),
        sorted(aliases or {}),
        target_file,
    )

    if is_toml_target(target_file):
        from scifor.project.entities_file import render_path_input_value

        err = write_entity(
            target_file,
            section="path_inputs",
            name=name,
            rendered=render_path_input_value(
                template, root_folder, alternate_templates, aliases, key_regex
            ),
        )
    else:
        from scifor.project.source_edit import render_path_input

        rendered = render_path_input(
            template,
            root_folder,
            alternate_templates,
            name=name,
            aliases=aliases,
            key_regex=key_regex,
        )
        line = f"\n{name} = {rendered}\n"
        err = _append_and_refresh(line, target_file)

    if err:
        return err
    return {"ok": True, "name": name}


def update_path_input(
    name: str,
    template: str,
    root_folder: "str | None" = None,
    alternate_templates: "list[dict] | None" = None,
    aliases: "dict | None" = None,
    key_regex: "dict | None" = None,
) -> dict:
    """Rewrite an existing PathInput declaration in place.

    Note the asymmetry documented in
    ``docs/claude/entity-editability-model.md`` Rule 2: *adding* an alternate
    template is always safe, whereas *replacing* the primary template changes
    what prior runs content-match against. D7's name-history table is what
    keeps that non-destructive.

    An empty template is refused here rather than written: it renders as a
    declaration ``scidb.project.entities`` rejects ("missing a 'template' string"),
    so the write would go through, fail verification, and be rolled back --
    telling the user their edit "no longer resolves" when the real problem
    is a blank field. Editing only the root folder of a PathInput whose
    template box is empty is exactly how that happens.
    """
    if not (template or "").strip():
        logger.info(
            "[path_input_service] Refusing to update %r: empty template "
            "(root_folder=%r)",
            name,
            root_folder,
        )
        return {
            "ok": False,
            "error": (
                f"'{name}' needs a path template — a root folder alone is not "
                f"a PathInput."
            ),
        }

    err = key_regex_error(key_regex, alternate_templates)
    if err:
        logger.info("[path_input_service] Refusing to update %r: %s", name, err)
        return {"ok": False, "error": err}

    from scifor.project.entities_file import render_path_input_value
    from scifor.project.source_edit import render_path_input

    from scistack_gui.matlab.parser import render_matlab_path_input
    from scistack_gui.services.target_file_service import update_declaration

    logger.info(
        "[path_input_service] update_path_input: name=%r template=%r "
        "root_folder=%r %d alternate(s) aliases=%s key_regex=%s",
        name,
        template,
        root_folder,
        len(alternate_templates or []),
        aliases or {},
        key_regex or {},
    )
    return update_declaration(
        "path_input",
        name,
        python_expr=render_path_input(
            template,
            root_folder,
            alternate_templates,
            name=name,
            aliases=aliases,
            key_regex=key_regex,
        ),
        matlab_expr=render_matlab_path_input(
            template,
            root_folder,
            alternate_templates,
            name=name,
            aliases=aliases,
            key_regex=key_regex,
        ),
        toml_expr=render_path_input_value(
            template, root_folder, alternate_templates, aliases, key_regex
        ),
    )


#: Rows the panel lists; the counts are of all of them.
MAX_PREVIEW_ROWS = 50


def save_locations(name: str, pipeline_id: "str | None") -> dict:
    """The files *name*'s template finds and the location each one is, on the
    tab *pipeline_id*: what a step reading it will save under. Discovery and
    the tab's key values are the run's own (scifor's ``discover`` and
    ``fix_discovered_combos``), so the list cannot differ from the run.

    ``{keys, rows: [[value per key]], total, files, files_inside (this tab's
    Within), from_tab: {key: [..]},
    not_in_path: [keys no file and no tab gives], error}``."""
    from scifor import PathInput
    from scifor.foreach import fix_discovered_combos

    from scistack_gui.project import registry
    from scistack_gui.runtime.db import db_connection, get_db
    from scistack_gui.services import key_scope_service

    declared = registry.get_path_inputs_registry().get(name)
    if declared is None:
        raise KeyError(f"PathInput '{name}' is not declared")
    specs = [declared] if isinstance(declared, PathInput) else list(declared.alternatives)
    with db_connection("save_locations"):
        db = get_db()
        schema = list(db.dataset_schema_keys)
        within = key_scope_service.pipeline_values(db, pipeline_id)
    # The disk walk is outside the database lock: a network folder can take long.
    files, inside, seen, in_path = 0, 0, {}, set()
    for spec in specs:
        placeholders = set(spec.placeholder_keys())
        in_path |= placeholders
        found = spec.discover()
        files += len(found)
        named = {k: v for k, v in within.items() if k in placeholders}
        inside += len(fix_discovered_combos(found, named, placeholders))
        for combo in fix_discovered_combos(found, within, placeholders):
            seen.setdefault(tuple(str(combo.get(k, "")) for k in schema), None)
    from_tab = {k: v for k, v in within.items() if k not in in_path}
    keys = [k for k in schema if k in in_path or k in from_tab]
    rows = [[v for k, v in zip(schema, row) if k in keys] for row in seen]
    out = {
        "keys": keys,
        "rows": rows[:MAX_PREVIEW_ROWS],
        "total": len(rows),
        "files": files,
        "files_inside": inside,
        "from_tab": from_tab,
        "not_in_path": [k for k in schema if k not in keys],
    }
    logger.info(
        "[path_input_service] %s on %s: %d file(s), %d inside the tab -> %d location(s) by %s; from the tab %s; not in the path %s",
        name, pipeline_id, files, inside, len(rows), keys, from_tab, out["not_in_path"],
    )
    return out


def merged_declaration(name: str, sent: dict) -> dict:
    """:func:`update_path_input`'s arguments: what *name* declares now, with
    the fields in *sent* over it.

    The panel used to send the whole declaration, built from what it had last
    loaded. A second edit made before that reload arrived wrote the first one
    away without a word (an alias, 2026-12-24). The declaration is read here,
    at the write, so an edit can only change what it names.
    """
    from scistack_gui.domain.graph_builder import path_input_display
    from scistack_gui.project import registry

    declared = registry.get_path_inputs_registry().get(name)
    out = path_input_display(declared) if declared is not None else {"template": ""}
    sent = dict(sent)
    alias, pattern = sent.pop("alias", None), sent.pop("pattern", None)
    out.update(sent)
    if alias:
        aliases = {k: dict(v) for k, v in (out.get("aliases") or {}).items()}
        key, canonical = alias["key"].strip(), alias["canonical"].strip()
        row = aliases.setdefault(key, {})
        if alias.get("spellings"):
            # The canonical always matches itself: never stored as a spelling.
            row[canonical] = [
                s
                for s in dict.fromkeys([*row.get(canonical, []), *alias["spellings"]])
                if s != canonical
            ]
        else:
            row.pop(canonical, None)
        out["aliases"] = {k: v for k, v in aliases.items() if v}
    if pattern:
        regex = dict(out.get("key_regex") or {})
        if pattern.get("pattern"):
            regex[pattern["key"].strip()] = pattern["pattern"]
        else:
            regex.pop(pattern["key"].strip(), None)
        out["key_regex"] = regex
    logger.info(
        "[path_input_service] %s: changing %s", name, sorted([*sent, *(["alias"] if alias else []), *(["pattern"] if pattern else [])])
    )
    return out


def key_regex_error(
    key_regex: "dict | None", alternate_templates: "list[dict] | None" = None
) -> "str | None":
    """The first bad ``key_regex`` pattern, as a sentence, or ``None``.

    Checked BEFORE the write so the sidebar says "pattern does not compile"
    rather than the generic "no longer resolves" a rolled-back write gives.
    The rule itself is scifor's (``key_regex_pattern_error``), never a copy;
    whether a key is a placeholder is left to PathInput at verification.
    """
    from scifor import key_regex_pattern_error

    arms = [key_regex or {}] + [
        alt.get("key_regex") or {} for alt in (alternate_templates or [])
    ]
    for arm in arms:
        for key, pattern in arm.items():
            error = key_regex_pattern_error(pattern)
            if error is not None:
                return f"Pattern for {{{key}}}: {error}"
    return None




# ---------------------------------------------------------------------------
# Where a PathInput's files are: the data folder
# ---------------------------------------------------------------------------


def arms_of(declared) -> list:
    from scifor import PathInput

    return [declared] if isinstance(declared, PathInput) else list(declared.alternatives)


def written_folder(arm) -> "str | None":
    """The root folder *arm* declares: a root (``{lab_data}``), a full path, a
    folder in the project (``data``), or None for the project folder."""
    from scifor.pathinput import place_template

    from scistack_gui.project import registry

    root = str(arm.root_folder) if arm.root_folder is not None else None
    return place_template(arm.path_template, root, registry.get_project_root())[1]


def unset_folders(declared) -> list[str]:
    """The folders *declared* names that mean nothing on this computer (a root
    without a folder, another system's path), as written. THE test the startup
    notice, a library's form and a run's refusal share. The disk is not asked:
    a folder that is only not mounted now is refused at the run itself."""
    from scifor.project.machine import unresolvable_here

    written = {written_folder(arm) for arm in arms_of(declared)} - {None}
    return sorted(w for w in written if unresolvable_here(w) is not None)


def _same_folder(a: "str | None", b: "str | None") -> bool:
    from scifor.project.machine import path_below

    return a is not None and b is not None and path_below(a, b) == ""


def _sharing(folder: "str | None") -> list[str]:
    """The PathInputs whose files are in *folder* (as written). The project
    folder is shared by nothing: it is not a location to move."""
    from scistack_gui.project import registry

    return sorted(
        name for name, declared in registry.get_path_inputs_registry().items()
        if any(_same_folder(written_folder(a), folder) for a in arms_of(declared))
    )


def data_folder(name: str) -> dict:
    """Where *name*'s files are on this computer: ``{written, root, folder,
    missing (why the folder is not here, or None), shared_with, editable}``.
    ``written`` None is the project folder, which needs no more said; for a
    folder inside it (``data``) ``root`` and ``folder`` are None. A
    PathInput declared in code is editable here when it names a root: only
    this computer's folder changes."""
    from scifor.project.machine import root_name

    from scistack_gui.project import registry
    from scistack_gui.services.target_file_service import entity_editability

    declared = registry.get_path_inputs_registry().get(name)
    if declared is None:
        raise KeyError(f"PathInput '{name}' is not declared")
    arm = arms_of(declared)[0]
    written = written_folder(arm)
    root = root_name(written or "")
    missing = arm.missing_root() if written is not None else None
    out = {
        "written": written,
        "root": root,
        "folder": arm.data_folder() if written is not None else None,
        "missing": missing,
        "shared_with": [n for n in _sharing(written) if n != name],
        "editable": (root is not None and written == f"{{{root}}}")
        or bool(entity_editability("path_input", name).get("editable")),
    }
    if missing and root and arm.folder_text().endswith("not set on this computer"):
        out["folder"] = None
    return out


def set_data_folder(name: str, folder: "str | None", only_this: bool = False) -> dict:
    """Say where *name*'s files are on this computer. THE one way the GUI
    changes it.

    The path is always ``folder + template``; the template is never touched.
    Outside the project the folder goes to ``~/.scistack/machine.toml`` and the
    declaration holds only its name, so the project never says where anyone's
    data is. Inside the project it is written from there (``data``), however it
    was given. None is the project folder itself.

    Every PathInput declared in the same folder moves with it unless
    *only_this*: opening a project on another computer is then one choice."""
    import os
    from pathlib import Path

    from scifor.project import machine

    from scistack_gui.project import registry
    from scistack_gui.services.target_file_service import entity_editability

    def refused(error: str) -> dict:
        logger.warning("[path_input_service] %s: root folder %r refused: %s", name, typed, error)
        return {"ok": False, "error": error}

    typed = folder = (folder or "").strip() or None
    declared = registry.get_path_inputs_registry()
    if name not in declared:
        return refused(f"PathInput '{name}' is not declared")
    project = registry.get_project_root()
    if folder is not None:
        # Asked before is_dir: "/home/me" on Windows is "\home\me" of the drive.
        why = machine.unresolvable_here(folder)
        if why is None:
            folder = machine.expand_roots(folder)
            if machine.is_relative(folder):
                if project is None:
                    why = "give its full path"
                else:
                    folder = os.path.normpath(project / folder.replace("\\", "/"))
        if why is None and not Path(folder).is_dir():
            why = "there is no such folder on this computer"
            if folder != typed:
                why += f" ({folder})"
        if why is not None:
            return refused(f"{typed}: {why}")
    below = "" if folder is None else machine.path_below(folder, project) if project is not None else None
    inside = below is not None

    was = written_folder(arms_of(declared[name])[0])
    root = machine.root_name(was or "")
    names = [name] if only_this or was is None else _sharing(was)

    if (
        not inside and root is not None and was == f"{{{root}}}"
        and (not only_this or _sharing(was) == [name])
        and not _in_project_settings(was, project)
    ):
        # The declarations already say this root: only this computer changes,
        # so a PathInput declared in code can be pointed at its folder too.
        try:
            machine.set_root(root, folder, replace=True)
        except (ValueError, OSError) as e:
            return refused(str(e))
        logger.info("[path_input_service] %s: root {%s} -> %s, shared by %s", name, root, folder, names)
        return {"ok": True, "moved": names, "locked": []}

    locked = [n for n in names if not entity_editability("path_input", n).get("editable", True)]
    if name in locked:
        return refused(f"'{name}' is declared in code; change its folder there.")
    if inside:
        written = below or None
    else:
        written = _new_root(folder, project)
        if isinstance(written, dict):
            return refused(written["error"])
    moved = []
    for n in names:
        if n in locked:
            continue
        result = update_path_input(n, **_with_folder(declared[n], was, written, project))
        if not result.get("ok"):
            return {**result, "moved": moved, "locked": locked}
        moved.append(n)
    logger.info(
        "[path_input_service] %s: data folder %s -> %s (%s); moved %s, declared in code %s",
        name, was or "(project folder)", written or "(project folder)", folder, moved, locked,
    )
    return {"ok": True, "moved": moved, "locked": locked}


def _in_project_settings(written: str, project) -> bool:
    """Whether ``scistack.toml`` uses the root *written* too (a library folder,
    the database): moving it for a PathInput would move those with it."""
    from scifor.project.config import CONFIG_FILENAME

    path = project / CONFIG_FILENAME if project is not None else None
    return path is not None and path.is_file() and written in path.read_text(encoding="utf-8")


def _new_root(folder: str, project) -> "str | dict":
    """``{name}`` for *folder*, saved on this computer; or the refusal."""
    from scifor.project import machine

    root = machine.root_for(folder, project.name if project is not None else "project")
    try:
        machine.set_root(root, folder)
    except (ValueError, OSError) as e:
        return {"ok": False, "error": str(e)}
    return f"{{{root}}}"


def _with_folder(declared, was: "str | None", written: "str | None", project) -> dict:
    """:func:`update_path_input`'s arguments for *declared* with every arm that
    was in the folder *was* now in *written*."""
    from scifor.pathinput import place_template

    from scistack_gui.domain.graph_builder import path_input_display

    shown = path_input_display(declared)
    fields = []
    for arm, now in zip(arms_of(declared), [shown, *shown["alternate_templates"]], strict=True):
        root = str(arm.root_folder) if arm.root_folder is not None else None
        template, folder = place_template(arm.path_template, root, project)
        if folder == was or _same_folder(folder, was):
            folder = written
        fields.append({**now, "template": template, "root_folder": folder})
    return {**fields[0], "alternate_templates": fields[1:]}
