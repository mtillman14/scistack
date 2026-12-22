"""
Parse the project configuration from scistack.toml, the only config file
(2026-10-08: pyproject.toml is packaging metadata and is never read as config;
see scifor.project.config.CONFIG_FILENAME).

Supports multi-source pipeline discovery: explicit .py modules,
pip-installed packages, auto-discovered entry-point plugins, and
MATLAB .m files.
"""

import glob as _glob
import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from scifor.project.discovery import (
    authored_library_dirs,
    ensure_authored_libraries_importable,
    library_dir_conflicts,
    is_test_path,
    own_package_dir,
)
from scifor.project.config import (
    CONFIG_FILENAME,
    config_path_at,
    load_config_file,
    read_project_config,
)

from scistack_gui.stores import history
# NOTE: nothing walks upward for a config any more, here or in scidb. The GUI
# DECIDES the root (resolve_project_root); registry.load_from_config pins it
# into scifor.project_root, the one holder every layer reads.

logger = logging.getLogger(__name__)

# Default location of the glue-node directory, relative to the project root.
# Sits beside ``src/scistack_entities.toml`` (scidb's DEFAULT_ENTITIES_RELPATH)
# because both are GUI-owned write targets, not user modules.
DEFAULT_GLUE_RELPATH = "src/scistack_glue"
DEFAULT_FUNCTIONS_RELPATH = "src/scistack_functions"


def _config_path(project_root: Path, raw) -> Path:
    """A path *read from* scistack.toml, made absolute.

    Every raw config value goes through here rather than
    ``_normalize(project_root / raw)`` so that separator handling lives in
    exactly one place -- ``scifor.project.config.resolve_config_path``, which the
    non-GUI readers (``scidb.project.entities``) use too. A config written on
    Windows records ``src\\scistack_entities.toml``; joined naively on macOS
    that names a backslashed FILE in the project root, which is how classdef
    stubs ended up in the root instead of beside the entities file. A
    Windows-absolute value (``Y:\\LabMembers\\...``) has no meaning here at
    all and is left alone to fail as a missing path, with a warning, rather
    than being glued onto the project root.
    """
    from scifor.project.config import resolve_config_path

    return _normalize(resolve_config_path(project_root, str(raw)))


def _skip_unresolvable(entry: str, label: str) -> bool:
    """Whether a ``modules``/MATLAB list entry names nothing on this machine
    (an unmapped ``{root}``, another platform's absolute path) and is skipped.

    DEBUG only: the ``machine_config_paths`` startup notice reports these
    once (startup.check_machine_config_paths). They used to be a "File does
    not exist" load error on every refresh (22x in scistack.log 2026-10-19).
    """
    from scifor.project.machine import unresolvable_here

    reason = unresolvable_here(str(entry))
    if reason is None:
        return False
    logger.debug("[config] %s entry %r skipped: %s", label, entry, reason)
    return True


def _config_pattern(entry: str) -> str:
    """A glob pattern read from the config, with separators this platform
    understands. The Path form goes through :func:`_config_path`; a glob is
    expanded as text, so it needs the string half of the same rule."""
    from scifor.project.config import normalize_config_separators

    return normalize_config_separators(entry)


def _normalize(p) -> Path:
    """Return *p* as an absolute, normalized :class:`Path` without following
    symlinks or canonicalizing Windows mapped drives.

    ``Path.resolve()`` on Windows rewrites mapped-drive paths like
    ``y:\\foo`` to their UNC target ``\\\\server\\share\\foo``. VS Code 1.75+
    refuses to open UNC paths unless the host is in
    ``security.allowedUNCHosts`` — which means every file opened via the
    GUI's ``reveal_in_editor`` would fail with "UNC host … access is not
    allowed".

    ``os.path.abspath`` + ``os.path.normpath`` make the path absolute and
    collapse ``.``/``..`` segments while preserving the drive-letter form
    the user supplied, so stored paths continue to work anywhere VS Code
    can open them (and MATLAB accepts either form).

    Callers that genuinely need canonical-form comparison (e.g. the
    variables-vs-functions dedupe set) should still use ``.resolve()``
    directly — that's comparison-only and doesn't leak into stored paths.
    """
    return Path(os.path.normpath(os.path.abspath(str(p))))


def _identity_key(p) -> "tuple[int, int] | None":
    """A value equal for two paths naming the same file on disk, or ``None``
    when that can't be determined (path missing, stat refused, filesystem
    reports no usable inode).

    ``(st_dev, st_ino)`` is what ``os.path.samefile`` compares internally;
    using it directly keeps dedupe linear (one stat per path) instead of
    quadratic (one samefile per pair).
    """
    try:
        st = os.stat(p)
    except OSError:
        return None
    # Some filesystems report st_ino == 0, meaning "no file id available".
    if not st.st_ino:
        return None
    return (st.st_dev, st.st_ino)


def _same_path(a, b) -> bool:
    """Whether *a* and *b* name the same file/directory, despite spelling.

    :func:`_normalize` deliberately preserves the spelling the caller
    supplied, so a Windows mapped drive and its UNC target (``y:\\proj`` vs
    ``\\\\server\\share\\proj``) never compare equal as paths. That is
    correct for *storing* a path and wrong for *comparing* two, and the gap
    is what let a fresh scistack.toml get seeded with both spellings of one
    project: every file in it was then discovered, parsed and registered
    twice (35 "shadows previous definition" warnings, discovery errors
    doubling 17 -> 36 in one session).

    Falls back to normalized equality when file identity is unavailable, so
    a path that doesn't exist yet behaves exactly as it did before.

    **Case is compared the way the platform compares it** (2026-09-22).
    ``os.path.normcase`` lowercases on Windows and is the identity on POSIX,
    which is exactly the rule wanted: ``y:\\proj\\grSides.m`` and
    ``Y:\\proj\\grSides.m`` are one file on Windows and two on Linux. The
    ``_identity_key`` test above cannot be relied on to catch it, because a
    network share frequently reports ``st_ino == 0`` and that test then
    returns ``None`` — which is precisely the setup where this bit: a mapped
    SMB drive, where 20 project functions were each registered twice under
    the two spellings and every one logged a "shadows previous definition"
    warning.
    """
    na, nb = _normalize(a), _normalize(b)
    if na == nb or os.path.normcase(str(na)) == os.path.normcase(str(nb)):
        return True
    key_a = _identity_key(a)
    return key_a is not None and key_a == _identity_key(b)


def _is_under(path: Path, directory: Path) -> bool:
    """Whether *path* lies inside *directory*: a lexical prefix test with the
    platform's case rule (``os.path.normcase``).

    Deliberately not :func:`_same_path` per parent (two ``stat`` calls each,
    for every file of a folder scan): every caller derives both paths from
    the same project-root spelling, so the spellings agree by construction.
    """
    p = os.path.normcase(os.path.normpath(str(path)))
    d = os.path.normcase(os.path.normpath(str(directory)))
    return p.startswith(d.rstrip(os.sep) + os.sep)


def _dedupe_same_paths(paths: list[Path], what: str) -> list[Path]:
    """Drop paths already present under a different spelling, first wins.

    Applied to every resolved discovery list so that a config which *already*
    lists one directory twice (as a mapped drive and as its UNC target) is
    repaired on load — no migration step, and it covers hand-written configs
    that list a directory and a file inside it.
    """
    unique: list[Path] = []
    seen_norm: set[Path] = set()
    seen_ids: set[tuple[int, int]] = set()
    for p in paths:
        norm = _normalize(p)
        if norm in seen_norm:
            continue
        ident = _identity_key(p)
        if ident is not None and ident in seen_ids:
            continue
        seen_norm.add(norm)
        if ident is not None:
            seen_ids.add(ident)
        unique.append(p)
    dropped = len(paths) - len(unique)
    if dropped:
        logger.info(
            "[config] Dropped %d duplicate %s (same file via different path "
            "spellings)",
            dropped,
            what,
        )
    return unique


@dataclass
class SciStackConfig:
    """Parsed scistack.toml configuration."""

    project_root: Path
    """Directory containing the scistack.toml."""

    modules: list[Path] = field(default_factory=list)
    """Resolved absolute paths to user .py files."""

    entities_file: Path | None = None
    """The TOML file GUI-created Variables/Parameters/PathInputs are written
    to (default ``src/scistack_entities.toml``, see
    :func:`set_entities_file`).

    **The only file the GUI writes entity declarations into.** Declarations
    in ``.py`` modules and MATLAB entities scripts are still discovered --
    see ``variable_file`` and ``matlab_entities_file`` below -- but are
    read-only, the same contract that has always applied to a declaration
    outside the designated entities file
    (docs/claude/entity-editability-model.md). Its format is owned by
    ``scidb.project.entities``."""

    glue_dir: Path | None = None
    """Directory GUI-created **glue nodes** are written into (default
    ``src/scistack_glue/``, one ``.py``/``.m`` file per node).

    This **widens the GUI's writable surface** from ``entities_file`` alone to
    ``entities_file + glue_dir`` — a deliberate amendment to
    ``docs/claude/entity-editability-model.md``'s confinement rule, not an
    oversight. The spirit is preserved: still one designated, GUI-owned
    location; still never a user's hand-written module. A ``glue_`` function
    found anywhere else is discovered and usable, but read-only.

    The file is persistence, not a place the user navigates to — glue is
    written and edited through the GUI's code panel (D1a)."""

    functions_dir: Path | None = None
    """Directory GUI-created **functions** are written into (default
    ``src/scistack_functions/``, one ``.py`` file per function, edited in the
    GUI's code panel). The third writable surface, under the same rule as
    ``glue_dir``: one designated, GUI-owned location, never a user's
    hand-written module. A function found anywhere else is discovered and
    usable, but read-only in the GUI."""

    variable_file: Path | None = None
    """A ``.py`` file of entity declarations, **read-only**.

    This was the write target before the entities file became TOML. It is
    kept as a discovery input so an existing project's declarations keep
    appearing in the GUI: :func:`load_config` folds it into ``modules``, so
    it is scanned like any other module even when the config lists it
    nowhere else. Nothing writes to it any more."""

    packages: list[str] = field(default_factory=list)
    """Explicit pip-installed package names to scan."""

    auto_discover: bool = True
    """Whether to scan ``scistack.plugins`` entry points."""

    # MATLAB support
    matlab_functions: list[Path] = field(default_factory=list)
    """Resolved absolute paths to MATLAB .m function files."""

    matlab_variables: list[Path] = field(default_factory=list)
    """Resolved absolute paths to MATLAB .m classdef files (BaseVariable subclasses)."""

    matlab_addpath: list[Path] = field(default_factory=list)
    """MATLAB path entries (auto-derived from parent dirs of functions, variables, and variable_dir)."""

    matlab_variable_dir: Path | None = None
    """Directory where ``create_variable`` writes new .m classdef files.

    Distinct from ``matlab_entities_file`` and NOT merged into it: a
    ``BaseVariable`` subclass is a *type*, and MATLAB requires one public
    classdef per file named after the file, so variables cannot live in the
    shared entities script.

    ``None`` is not a refusal to write classdefs: the destination then falls
    back to :func:`scimatlab.stubs.variable_stub_dir` (a directory beside
    the entities file), which is what both ``materialize_variable_stubs``
    and ``+scidb/entities.m`` use, and which ``load_config`` adds to
    ``matlab_addpath``. This field stays configured-only because
    :attr:`has_matlab` keys off it — defaulting it would make every
    Python-only project with an entities file load the MATLAB registry."""

    matlab_entities_file: Path | None = None
    """A MATLAB script of ``NAME = scidb.Parameter(...)`` top-level
    bindings, **read-only**.

    The MATLAB counterpart of ``variable_file``, and demoted for the same
    reason: ``entities_file`` (TOML) is language-neutral, so both languages
    now write to one file and read it through ``scidb.project.entities``. Existing
    scripts keep being parsed and shown (``matlab_registry.load_entities_script``);
    the GUI just never writes one."""

    matlab_sources: list[Path] = field(default_factory=list)
    """Unclassified .m files, from folder-scan fallback OR an explicit
    ``[matlab] sources = [...]`` config entry. Each file is classified
    per-content (variable vs. function) by
    :func:`scistack_gui.matlab.parser.classify_matlab_file` rather than
    being pre-sorted into ``matlab_functions``/``matlab_variables`` by the
    user. This is the field the GUI's Paths popup writes to (via
    :func:`add_path`) so a single added directory works for MATLAB without
    the user declaring function-vs-variable up front."""

    @property
    def has_matlab(self) -> bool:
        """Whether anything here needs ``matlab_registry`` to be loaded.

        One predicate, because every caller that decided this inline
        (bootstrap, both of server.py's startup paths) tested only
        ``functions``/``variables``/``sources`` -- so a project declaring
        its entities *only* in ``[matlab] entities_file`` never got its
        PathInputs and Parameters scanned at all, and they silently did not
        exist in the GUI.
        """
        return bool(
            self.matlab_functions
            or self.matlab_variables
            or self.matlab_sources
            or self.matlab_entities_file is not None
            or self.matlab_variable_dir is not None
        )


def _fold_code_dir(project_root: Path, section: dict, key: str, modules: list) -> "Path | None":
    """Resolve a GUI code directory (``glue_dir``, ``functions_dir``) from the
    config *section* and append its ``.py`` files to *modules* (in place), so
    ordinary discovery finds them. A hand-written config never lists these
    files, so load_config does. Returns the directory, or ``None``."""
    logger.info("[config] Processing %s", key)
    raw = section.get(key)
    if raw is None:
        logger.debug("[config] No %s configured", key)
        return None
    directory = _config_path(project_root, raw)
    logger.info("[config] %s set to: %s", key, directory)
    if directory.is_dir():
        found = [p for p in _walk_source_files(directory, ".py") if not _is_test_file(p)]
        new_files = [p for p in found if not any(_same_path(p, m) for m in modules)]
        modules.extend(new_files)
        logger.info(
            "[config] %s contributed %d module file(s) (%d already covered)",
            key,
            len(new_files),
            len(found) - len(new_files),
        )
    return directory


def listed_path(paths: list[Path], path: Path) -> "Path | None":
    """*path* as *paths* spells it, or ``None``. Lexical (no ``stat``): the
    callers' paths come from the config itself."""
    key = os.path.normcase(str(_normalize(path)))
    return next((p for p in paths if os.path.normcase(str(p)) == key), None)


def track_new_code_file(config: SciStackConfig, path: Path) -> bool:
    """Add a file the GUI just created to the loaded *config*, where the next
    :func:`load_config` would put it. False when that cannot be told without
    re-reading the config; the caller then does the full reload.

    A ``.py`` in a GUI code directory is always discovered
    (:func:`_fold_code_dir`). A ``.m`` is only when ``matlab.sources`` covers
    the directory, which another ``.m`` already found there shows.
    """
    if _is_test_file(path):
        return False
    code_dirs = [d for d in (config.glue_dir, config.functions_dir) if d is not None]
    home = next((d for d in code_dirs if _is_under(path, d)), None)
    if home is None:
        return False
    if path.suffix == ".py":
        files = config.modules
    elif any(_is_under(p, home) for p in config.matlab_sources):
        files = config.matlab_sources
    else:
        return False
    if listed_path(files, path) is None:
        files.append(path)
    return True


def load_config(project_path: Path | None, db_path: Path) -> SciStackConfig:
    """Load a SciStackConfig from the project's scistack.toml.

    Parameters
    ----------
    project_path
        Explicit path to a config file *or* a project directory. If ``None``,
        the project root comes from :func:`resolve_project_root` — the folder
        the user opened, **not** anywhere near the database.
    db_path
        Path to the .duckdb file. Used only as
        :func:`resolve_project_root`'s last-resort fallback; it does not
        otherwise influence which project this is.

    Raises
    ------
    FileNotFoundError
        If an explicit ``project_path`` was given and does not exist on disk.
        (When no scistack.toml can be *located*, this function
        no longer raises — it falls back to scanning the project root for
        ``.py``/``.m`` files directly. See :func:`_folder_scan_config`.)
    ValueError
        If the located scistack.toml holds an invalid value.
    """
    logger.info(
        "[config] Locating config file (project_path=%s, db_path=%s)",
        project_path,
        db_path,
    )
    root = resolve_project_root(project_path, db_path)
    toml_path = locate_config_at(root)
    if toml_path is None:
        # Folder-scan the PROJECT, not the database's directory. Scanning
        # next to the .duckdb is what produced "0 .py, 0 .m" for a project
        # whose code lives on another drive entirely.
        logger.info(
            "[config] No scistack.toml found; falling back to "
            "folder-scan discovery rooted at %s",
            root,
        )
        return _folder_scan_config(root)
    project_root = toml_path.parent
    logger.info("[config] Found config at %s", toml_path)
    # The libraries this project authors (libs/<name>/) are importable for
    # the whole session before anything asks for them: the MATLAB sources
    # below locate a library by find_spec (plan-library-fork-chain O1).
    ensure_authored_libraries_importable(project_root)

    # What each key MEANS (types, defaults) is scifor.project.config's; this
    # function turns those entries into the files the registry discovers.
    logger.info("[config] Loading TOML file")
    project = read_project_config(toml_path)
    # The whole file is the config (an empty one is all defaults).
    section = dict(project.section)
    logger.debug("[config] Config keys: %s", list(section.keys()))

    # --- modules ---
    logger.info("[config] Processing modules list")
    raw_modules = list(project.modules)
    logger.debug("[config] Found %d module entries in config", len(raw_modules))
    modules: list[Path] = []
    for entry_idx, entry in enumerate(raw_modules):
        logger.debug(
            "[config] Processing module entry %d/%d: %s",
            entry_idx + 1,
            len(raw_modules),
            entry,
        )
        if _skip_unresolvable(entry, "modules"):
            continue
        if any(c in entry for c in ("*", "?", "[")):
            # Glob pattern (e.g. "pipelines/*.py")
            logger.debug("[config] Entry is a glob pattern")
            matched = sorted(
                Path(m)
                for m in _glob.glob(
                    str(project_root / _config_pattern(entry)),
                    recursive=True,
                )
                if m.endswith(".py")
            )
            if not matched:
                logger.warning("[config] modules glob matched no .py files: %s", entry)
            else:
                logger.debug("[config] Glob matched %d .py files", len(matched))
            modules.extend(matched)
        else:
            p = _config_path(project_root, entry)
            if p.is_dir():
                # Recursively discover all .py files in the directory,
                # pruning noise dirs (.venv, node_modules, etc.) the same
                # way folder-scan mode does -- otherwise a bare directory
                # entry sweeps in far more than the user intended.
                logger.debug("[config] Entry is a directory, searching for .py files")
                found = _walk_source_files(p, ".py")
                if not found:
                    logger.warning(
                        "[config] modules directory contains no .py files: %s",
                        p,
                    )
                else:
                    logger.debug("[config] Found %d .py files in directory", len(found))
                modules.extend(found)
            else:
                if not p.exists():
                    logger.warning(
                        "[config] Module listed in scistack.toml not found: %s",
                        p,
                    )
                else:
                    logger.debug("[config] Adding module file: %s", p)
                modules.append(p)

    before_count = len(modules)
    modules = [p for p in modules if not _is_test_file(p)]
    excluded_count = before_count - len(modules)
    if excluded_count:
        logger.debug(
            "[config] Excluded %d test file(s) from modules discovery", excluded_count
        )
    modules = _dedupe_same_paths(modules, "module file(s)")
    modules = _without_own_package_files(project_root, modules, "modules")
    logger.info("[config] Resolved %d module files total", len(modules))

    # --- entities_file (TOML, the write target) ---
    #
    # scidb owns "where is this project's entities file" (CLAUDE.md NOTE 3);
    # this used to read the key here instead, which meant it MISSED scidb's
    # conventional-path fallback. A project with a pre-existing
    # src/scistack_entities.toml and no entities_file key therefore had its
    # entities read by scidb and by MATLAB and never loaded into the GUI
    # registry -- see .claude/plan-preexisting-entities-on-db-create-26-09-10.md
    # and resolve_entities_path for the full rule, including the `""`
    # opt-out that clear_entities_file writes.
    logger.info("[config] Processing entities_file")
    from scifor.project.entities_file import resolve_entities_path

    entities_file: Path | None = resolve_entities_path(project_root, section)
    from scifor.project.entities_file import unread_entities_files

    unread_entities_files(project_root, entities_file)  # WARNs per file
    if entities_file is None:
        logger.info(
            "[config] No entities file for %s (no entities_file key and no "
            "conventional src/scistack_entities.toml, or an explicit opt-out)",
            project_root,
        )
    elif section.get("entities_file"):
        logger.info("[config] entities_file set to: %s (declared in %s)",
                    entities_file, toml_path)
    else:
        logger.info(
            "[config] entities_file set to: %s (conventional path; %s declares "
            "no entities_file key)",
            entities_file,
            toml_path,
        )

    # --- glue_dir and functions_dir: the GUI's code surfaces, one file per
    # glue node / per GUI-created function. Folded into modules so what the
    # GUI writes is found by ordinary discovery: real functions in real
    # files, no new discovery path. ---
    glue_dir = _fold_code_dir(project_root, section, "glue_dir", modules)
    functions_dir = _fold_code_dir(project_root, section, "functions_dir", modules)

    # --- variable_file (legacy .py declarations, read-only) ---
    logger.info("[config] Processing variable_file")
    variable_file: Path | None = None
    raw_vf = project.variable_file
    if raw_vf is not None:
        variable_file = _config_path(project_root, raw_vf)
        # Folded into modules so its declarations are still discovered even
        # if nothing else in the config covers it. Before the entities file
        # became TOML this was guaranteed by set_variable_file, which always
        # added it -- a hand-written config never had that guarantee, and
        # now that nothing writes the key, nothing maintains it either.
        if not _covered_by_modules(variable_file, raw_modules, project_root):
            modules.append(variable_file)
            logger.info(
                "[config] Added read-only variable_file %s to modules for "
                "discovery (no other config entry covers it)",
                variable_file,
            )
        else:
            logger.debug(
                "[config] variable_file %s is already covered by modules",
                variable_file,
            )
    else:
        logger.debug("[config] No variable_file configured")

    # --- packages ---
    logger.info("[config] Processing packages list")
    packages = list(project.packages)
    logger.debug("[config] Found %d packages: %s", len(packages), packages)
    # A library FOLDER the project can see (libs/<name>/, or one inside a
    # `modules` folder) is used without being listed: finding it is the step
    # (scifor.project.discovery.authored_library_dirs, the one owner).
    found = [n for n, _ in authored_library_dirs(project_root) if n not in packages]
    if found:
        logger.info("[config] library folder(s) found, used without a packages entry: %s", found)
        packages += found
    conflicting = [n for n in packages if n.split(".")[0] in library_dir_conflicts(project_root)]
    if conflicting:
        logger.error("[config] library(ies) %s are in two folders: not loaded (see the Libraries list)", conflicting)
        packages = [n for n in packages if n not in conflicting]

    library_packages = list(packages)  # as listed: the project's libraries
    packages = _with_own_package(project_root, packages)

    # --- auto_discover ---
    auto_discover = project.auto_discover
    logger.debug("[config] auto_discover = %s", auto_discover)

    # --- MATLAB section ([matlab] in scistack.toml) ---
    logger.info("[config] Processing MATLAB configuration")
    matlab_section = project.matlab

    matlab_functions = _resolve_glob_paths(
        project_root, list(matlab_section.functions), "matlab.functions"
    )
    matlab_variables = _resolve_glob_paths(
        project_root, list(matlab_section.variables), "matlab.variables"
    )
    # Unified, unclassified .m paths -- same auto-classify-per-file behavior
    # as folder-scan mode's matlab_sources (see classify_matlab_file), just
    # reachable from an explicit config too. This is what lets a single
    # GUI-added directory work for MATLAB without the user having to
    # declare "functions" vs. "variables" up front.
    matlab_sources = _without_library_files(
        project_root,
        _resolve_glob_paths(project_root, list(matlab_section.sources), "matlab.sources"),
        "matlab.sources",
    )
    matlab_sources += _library_matlab_sources(project_root, library_packages)
    matlab_variable_dir: Path | None = None
    raw_mvd = matlab_section.variable_dir
    if raw_mvd is not None:
        matlab_variable_dir = _config_path(project_root, raw_mvd)
        logger.debug("[config] matlab_variable_dir set to: %s", matlab_variable_dir)
    else:
        logger.debug("[config] No matlab_variable_dir configured")

    matlab_entities_file: Path | None = None
    raw_mef = matlab_section.entities_file
    if raw_mef is not None:
        matlab_entities_file = _config_path(project_root, raw_mef)
        logger.info(
            "[config] matlab_entities_file set to: %s", matlab_entities_file
        )
    else:
        logger.debug("[config] No matlab_entities_file configured")

    # Dedupe: any file in matlab.variables must not ALSO be parsed as a
    # plain function. This handles the common case where matlab.functions
    # points at a parent directory (e.g. "src/") containing it as a subtree.
    logger.info("[config] Deduplicating MATLAB functions vs variables")
    non_function_path_set = {p.resolve() for p in matlab_variables}
    original_fn_count = len(matlab_functions)
    matlab_functions = [
        p for p in matlab_functions if p.resolve() not in non_function_path_set
    ]
    excluded = original_fn_count - len(matlab_functions)
    if excluded:
        logger.info(
            "[config] Excluded %d file(s) from matlab.functions because they are "
            "also declared in matlab.variables.",
            excluded,
        )

    # Derive addpath from parent directories of all MATLAB file paths.
    logger.info("[config] Deriving MATLAB addpath from file locations")
    addpath_set: set[Path] = set()
    from scistack_gui.matlab.parser import matlab_path_entry

    for p in matlab_functions:
        addpath_set.add(matlab_path_entry(p))
    for p in matlab_variables:
        addpath_set.add(matlab_path_entry(p))
    for p in matlab_sources:
        addpath_set.add(matlab_path_entry(p))
    if matlab_variable_dir is not None:
        addpath_set.add(matlab_variable_dir)
    if matlab_entities_file is not None:
        addpath_set.add(matlab_entities_file.parent)
    # Where classdef stubs for TOML-declared variables land when no
    # [matlab] variable_dir is configured. Included only for projects that
    # have MATLAB code at all -- a Python-only project never needs the
    # directory, and this must not be folded into the matlab_variable_dir
    # FIELD, whose non-None-ness is what makes has_matlab true.
    if entities_file is not None and matlab_variable_dir is None and (
        matlab_functions or matlab_variables or matlab_sources or matlab_entities_file
    ):
        try:
            from scimatlab.stubs import variable_stub_dir

            stub_dir = variable_stub_dir(project_root)
        except ImportError:  # scimatlab is optional; MATLAB is unusable without it
            stub_dir = None
        if stub_dir is not None:
            logger.info(
                "[config] No [matlab] variable_dir; classdef stubs for declared "
                "variables resolve to %s (added to the MATLAB path)",
                stub_dir,
            )
            addpath_set.add(stub_dir)
    matlab_addpath = sorted(addpath_set)
    logger.debug("[config] MATLAB addpath contains %d directories", len(matlab_addpath))

    logger.info("[config] Building final configuration")
    config = SciStackConfig(
        project_root=project_root,
        modules=modules,
        entities_file=entities_file,
        glue_dir=glue_dir,
        functions_dir=functions_dir,
        variable_file=variable_file,
        packages=packages,
        auto_discover=auto_discover,
        matlab_functions=matlab_functions,
        matlab_variables=matlab_variables,
        matlab_addpath=matlab_addpath,
        matlab_variable_dir=matlab_variable_dir,
        matlab_entities_file=matlab_entities_file,
        matlab_sources=matlab_sources,
    )
    logger.info(
        "[config] Configuration loaded from %s: %d modules, %d packages, auto_discover=%s, "
        "%d MATLAB functions, %d MATLAB variables, %d MATLAB sources; "
        "entities_file=%s (writable), variable_file=%s (read-only), "
        "matlab entities_file=%s (read-only)",
        toml_path,
        len(modules),
        len(packages),
        auto_discover,
        len(matlab_functions),
        len(matlab_variables),
        len(matlab_sources),
        entities_file,
        variable_file,
        matlab_entities_file,
    )
    _log_declaration_surfaces(config)
    return config


def _log_declaration_surfaces(config) -> None:
    """Name every file that can declare an entity, and say which may be written.

    The summary line above reports the three *configured* surfaces, and for a
    project with none of them set it prints three ``None``s -- which reads as
    "nothing declares entities here" even when a conventionally-named
    ``src/scistack_entities.py`` is being discovered as an ordinary module and
    is the only thing declaring the project's variables. That gap is what made
    ``Raw_EMG`` look like it came from nowhere (2026-09-01). So the surfaces
    are enumerated explicitly, including the ones nothing configured.
    """
    lines: list[str] = []

    if config.glue_dir is not None:
        lines.append(f"  writable  {config.glue_dir}  (glue nodes, one file each)")
    if config.functions_dir is not None:
        lines.append(f"  writable  {config.functions_dir}  (GUI-created functions, one file each)")

    if config.entities_file is not None:
        lines.append(f"  writable  {config.entities_file}  (TOML, GUI writes here)")
    else:
        lines.append(
            "  writable  <none configured> — the GUI has nowhere to declare "
            "entities; opening the project should have created one"
        )

    for path, why in (
        (config.variable_file, "legacy Python entities file"),
        (config.matlab_entities_file, "legacy MATLAB entities script"),
    ):
        if path is not None:
            lines.append(f"  read-only {path}  ({why})")

    # Conventionally-named entity modules picked up by ordinary discovery.
    # These declare real entities and are read-only, but nothing else names
    # them anywhere, so a variable from one appears to have no source at all.
    for module in config.modules:
        if Path(module).stem == "scistack_entities" and module != config.variable_file:
            lines.append(
                f"  read-only {module}  (discovered as a module; declares "
                f"entities but is not the configured entities_file)"
            )

    try:
        from scimatlab.stubs import variable_stub_dir

        stub_dir = variable_stub_dir(config.project_root)
    except Exception:  # pragma: no cover - reporting only
        stub_dir = None
    if stub_dir is not None:
        lines.append(f"  generated {stub_dir}  (MATLAB classdef stubs, not a source)")

    logger.info(
        "[config] Entity declaration surfaces for %s:\n%s",
        config.project_root,
        "\n".join(lines),
    )


def _resolve_glob_paths(
    project_root: Path,
    raw_entries: list,
    label: str,
) -> list[Path]:
    """Resolve a list of file paths / glob patterns relative to project_root.

    Each entry can be a single ``.m`` file, a directory (recursively walked
    for ``.m`` files), or a glob pattern (only ``.m`` matches are kept).
    """
    if not isinstance(raw_entries, list):
        raise ValueError(f"scistack.toml: {label} must be a list of file paths.")
    logger.debug("[config] Resolving %d entries for %s", len(raw_entries), label)
    result: list[Path] = []
    for entry_idx, entry in enumerate(raw_entries):
        logger.debug(
            "[config] Processing %s entry %d/%d: %s",
            label,
            entry_idx + 1,
            len(raw_entries),
            entry,
        )
        if _skip_unresolvable(entry, label):
            continue
        if any(c in entry for c in ("*", "?", "[")):
            # Glob pattern — expand and keep only .m files.
            logger.debug("[config] Entry is a glob pattern")
            matched = sorted(
                Path(p)
                for p in _glob.glob(
                    str(project_root / _config_pattern(entry)),
                    recursive=True,
                )
                if p.endswith(".m")
            )
            if not matched:
                logger.warning("[config] %s glob matched no .m files: %s", label, entry)
            else:
                logger.debug("[config] Glob matched %d .m files", len(matched))
            result.extend(matched)
        else:
            p = _config_path(project_root, entry)
            if p.is_dir():
                # Recursively discover all .m files in the directory,
                # pruning noise dirs and MATLAB private/@class
                # dirs the same way folder-scan mode does.
                logger.debug("[config] Entry is a directory, searching for .m files")
                found = _walk_source_files(p, ".m", matlab=True)
                if not found:
                    logger.warning(
                        "[config] %s directory contains no .m files: %s",
                        label,
                        p,
                    )
                else:
                    logger.debug("[config] Found %d .m files in directory", len(found))
                result.extend(found)
            else:
                if not p.exists():
                    logger.warning("[config] %s file not found: %s", label, p)
                else:
                    logger.debug("[config] Adding .m file: %s", p)
                result.append(p)

    before_count = len(result)
    result = [p for p in result if not _is_test_file(p)]
    excluded_count = before_count - len(result)
    if excluded_count:
        logger.debug(
            "[config] Excluded %d test file(s) from %s discovery",
            excluded_count,
            label,
        )
    result = _dedupe_same_paths(result, f"{label} path(s)")
    logger.debug("[config] Resolved %d total paths for %s", len(result), label)
    return result



# ---------------------------------------------------------------------------
# Which directory is "the project"?
# ---------------------------------------------------------------------------

_project_root_hint: Path | None = None
"""Set once at startup from ``--project-root`` (the VS Code workspace
folder) -- the launching context's statement of which folder the user
opened. See :func:`resolve_project_root`.

The extension also spawns the server with ``cwd`` set to that same folder,
so rules 2 and 3 there agree; the flag remains because a child process's
cwd is not something the server can rely on being meaningful."""


def set_project_root_hint(path: "Path | str | None") -> None:
    """Record the launching context's idea of the project root."""
    global _project_root_hint
    _project_root_hint = _normalize(path) if path is not None else None
    logger.info("[config] Project root hint set to %s", _project_root_hint)


def locate_config_at(root: Path) -> Path | None:
    """The ``scistack.toml`` in *root*, or ``None``.

    **Looks in that directory and nowhere else.** No upward walk: the
    project root is decided once, by :func:`resolve_project_root`, and the
    config file lives there by definition. Walking is what let the reader
    and the writer disagree — see :func:`resolve_project_root`.

    The location is ``scifor.project.config.config_path_at`` (its one owner).
    Existence only, not parseability, unlike scifor's ``project_config_at``:
    the GUI loads it next and must report a parse error, not treat a broken
    file as "no config".
    """
    candidate = config_path_at(_normalize(root))
    if candidate.exists():
        logger.debug("[config] Found %s at project root %s", CONFIG_FILENAME, root)
        return candidate
    logger.info("[config] No %s at project root %s", CONFIG_FILENAME, root)
    return None


def resolve_project_root(project_path: "Path | None", db_path: Path) -> Path:
    """**The** answer to "which directory is this project?".

    Every caller — reading config, writing config, placing the entities
    file — goes through here, so the reader and the writer cannot disagree.
    They used to: writing asked ``infer_project_root`` (which consulted
    ``--project-root``) while reading walked upward from the *database*
    directory. With a database on ``C:\\`` and a project on ``Y:\\`` that
    walk could never reach the project, so the GUI wrote a ``scistack.toml``
    it was then structurally incapable of reading back, and discovery
    silently stayed empty. See .claude/plan-unify-project-root.md.

    **The project root is the folder the user opened.** The database's
    location does not influence it (rule 4 is a last resort for a database
    opened with no session context at all). Order, most to least
    authoritative:

    1. An explicit ``--project``/``--module`` argument — the user naming a
       project outright.
    2. ``--project-root``, i.e. the VS Code workspace folder.
    3. The current working directory (browser/CLI, where the user launched
       from). ``scidb.project.entities`` already resolves this way.
    4. The database's own directory, with a warning.

    Deliberately does NOT search upward for a config file. A stray
    ``pyproject.toml`` in a parent directory — entirely plausible on a
    shared network drive — would otherwise capture every project beneath
    it. The cost is that opening a *subfolder* of a packaged repo no longer
    finds the config above it; open the repo root instead. The resolved
    root is logged on every load, and surfaced by
    :func:`describe_managed_paths`, so a wrong answer is visible rather
    than mysterious.

    An explicit ``project_path`` that doesn't exist is a hard error — that's
    a typo, not a missing-config situation.
    """
    if project_path is not None:
        p = _normalize(project_path)
        if p.is_file():
            # --module /path/to/pipeline.py, or --project /path/pyproject.toml
            logger.info("[config] Project root %s (from explicit path %s)", p.parent, p)
            return p.parent
        if p.is_dir():
            logger.info("[config] Project root %s (from explicit path)", p)
            return p
        raise FileNotFoundError(f"Path does not exist: {p}")

    if _project_root_hint is not None:
        logger.info(
            "[config] Project root %s (from --project-root)", _project_root_hint
        )
        return _project_root_hint

    cwd = _normalize(Path.cwd())
    if cwd.is_dir():
        logger.info("[config] Project root %s (working directory)", cwd)
        return cwd

    fallback = _normalize(db_path).parent
    logger.warning(
        "[config] Falling back to the database's own directory as the project "
        "root: %s -- pass --project-root to put project files elsewhere",
        fallback,
    )
    return fallback


# ---------------------------------------------------------------------------
# Folder-scan fallback (no scistack.toml present)
# ---------------------------------------------------------------------------

# Directories never worth walking into, for either language.
_NOISE_DIR_NAMES = {
    ".git",
    "__pycache__",
    ".venv",
    "venv",
    "node_modules",
    "build",
    "dist",
}


def _is_noise_dir(name: str) -> bool:
    return name in _NOISE_DIR_NAMES or name.startswith(".")


def _is_matlab_skip_dir(name: str) -> bool:
    """MATLAB directory conventions that must never be swept in as if their
    contents were standalone pipeline functions: ``private/`` helpers and
    ``@ClassName/`` method files. ``+package/`` folders ARE walked
    (portability Stage 10): their functions are named ``pkg.fn``
    (``matlab_parser.matlab_package_prefix``) and resolve through the folder
    above the package (``matlab_parser.matlab_path_entry``)."""
    return name == "private" or name.startswith("@")


def _is_test_dir(name: str) -> bool:
    return name.lower() in {"test", "tests"}


# MATLAB test-suite naming convention: a PascalCase ``Test`` prefix (e.g.
# ``TestForEach.m``) or suffix (e.g. ``SomeFeatureTest.m``). Deliberately
# case-sensitive on the ``T`` so a lowercase word like ``latest.m`` never
# matches.
_MATLAB_TEST_FILE_RE = re.compile(r"^(Test[A-Z]\w*|\w*Test)\.m$")


def _is_test_file(p: Path) -> bool:
    """True if *p* should be excluded from discovery as test-only: any
    directory component is ``test``/``tests``, a Python filename following
    ``test_*.py``/``*_test.py``, or a MATLAB filename following the
    ``Test*.m``/``*Test.m`` PascalCase convention. Functions, variables,
    constants, PathInputs, Sweeps, and submodules found exclusively in a
    file matching this rule are never scanned/imported in the first place,
    so they never reach the final discovery results."""
    if is_test_path(p):
        return True
    return bool(_MATLAB_TEST_FILE_RE.match(p.name))


def _walk_source_files(root: Path, suffix: str, *, matlab: bool = False) -> list[Path]:
    """Recursively find files ending in *suffix* under *root*, pruning noise
    directories (and, for MATLAB, private/class/package folders) as we go.
    Test directories and test-named files are excluded (see _is_test_file)."""
    results: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [
            d
            for d in dirnames
            if not _is_noise_dir(d)
            and not _is_test_dir(d)
            and not (matlab and _is_matlab_skip_dir(d))
        ]
        for fname in filenames:
            if fname.endswith(suffix):
                candidate = _normalize(Path(dirpath) / fname)
                if _is_test_file(candidate):
                    logger.debug(
                        "[config] Excluding test file from discovery: %s", candidate
                    )
                    continue
                results.append(candidate)
    return sorted(results)


def _own_package_dir(project_root: Path) -> "tuple[str, Path] | None":
    """``scifor.project.discovery.own_package_dir`` (the one owner), logged."""
    own = own_package_dir(project_root)
    logger.debug("[config] own package of %s: %s", project_root, own)
    return own


def _library_folders(project_root: Path) -> "list[tuple[str, Path]]":
    """Every library FOLDER the project can see
    (``scifor.project.discovery.authored_library_dirs``), plus those of a
    name found twice (used from neither, but their files are still never
    loose project code)."""
    folders = list(authored_library_dirs(project_root))
    folders += [(n, p) for n, places in library_dir_conflicts(project_root).items() for p in places]
    return folders


def _without_library_files(project_root: Path, files: list, what: str) -> list:
    """*files* minus those inside a library folder: a library's ``.m`` files
    come in once, through :func:`_library_matlab_sources`, even when a
    ``[matlab] sources`` folder also holds the library."""
    folders = _library_folders(project_root)
    kept = [p for p in files if not any(_is_under(p, d) for _, d in folders)]
    if len(kept) != len(files):
        logger.info(
            "[config] %s: %d file(s) of library folder(s) %s left to the library loader",
            what, len(files) - len(kept), [n for n, _ in folders],
        )
    return kept


def _without_own_package_files(project_root: Path, files: list, what: str) -> list:
    """*files* minus those inside the project's own package.

    That package is loaded as a package (:func:`_with_own_package`), never as
    loose files: importing ``src/<name>/x.py`` as a top-level module breaks
    its relative imports and loads it twice. Applies to a folder scan and to
    a ``modules`` entry that covers it (``"."``, which ``scidb.project`` seeds).

    The libraries the project AUTHORS (``libs/<name>/``,
    ``scifor.project.discovery.authored_library_dirs``) are packages too, loaded by
    name when listed: never as loose files.
    """
    packaged = _library_folders(project_root)
    own = _own_package_dir(project_root)
    if own is not None:
        packaged.append(own)
    if not packaged:
        return files
    kept = [p for p in files if not any(_is_under(p, d) for _, d in packaged)]
    if len(kept) != len(files):
        logger.info(
            "[config] %s: %d file(s) of package(s) %s left to the package loader",
            what,
            len(files) - len(kept),
            [n for n, _ in packaged],
        )
    return kept


def _library_matlab_sources(project_root: Path, libraries: list) -> list[Path]:
    """The ``.m`` files every listed library ships in its ``matlab/``
    folder (``scidb.project.library.matlab_dir``, located without running the
    package). They join ``matlab_sources``, so they are classified,
    registered (functions in ``+<lib>/`` named ``lib.fn``) and put on the
    MATLAB path (``matlab_parser.matlab_path_entry``: the ``matlab/``
    folder itself) exactly like the project's own. Import step I6."""
    from scidb.project.library import matlab_dir

    own = _own_package_dir(project_root)
    found: list[Path] = []
    for name in libraries:
        if not isinstance(name, str) or (own is not None and name == own[0]):
            continue
        folder = matlab_dir(name.split(".")[0])
        if folder is None:
            continue
        files = _walk_source_files(folder, ".m", matlab=True)
        logger.info(
            "[config] library %s ships %d MATLAB file(s) in %s", name, len(files), folder
        )
        found += files
    return found


def _with_own_package(project_root: Path, packages: list) -> list:
    """*packages* plus the project's own package, if it is one.

    The ONE place this happens, for both a scistack.toml config and a
    folder scan. The project's own code then flows through the same
    ``registry.load_from_config -> _load_packages`` pipeline used for
    execution; otherwise a function shown in "Discovered Code" would raise
    KeyError at run time (``registry.get_function`` never populated), and in
    a folder scan its files would be imported as loose modules, breaking
    the package's relative imports. Deliberately not lockfile-based: only
    ordinary packaging metadata, so any package manager works.
    """
    own = _own_package_dir(project_root)
    if own is None or own[0] in packages:
        return packages
    logger.info(
        "[config] Auto-folded the project's own package (%s) into packages", own[0]
    )
    return [*packages, own[0]]


def _folder_scan_config(root: Path) -> SciStackConfig:
    """Build a :class:`SciStackConfig` by scanning *root* directly for
    ``.py``/``.m`` files, with no config file at all.

    Python files become ``modules`` — identical to how an explicit
    ``modules = ["some_dir"]`` entry is already resolved, so
    :func:`scistack_gui.project.registry._load_file_modules` needs no changes.

    MATLAB files become ``matlab_sources`` — a single unified list, since a
    folder scan has no way to know in advance which files are functions vs.
    ``BaseVariable`` classdefs. Each file is classified individually by
    :func:`scistack_gui.matlab.parser.classify_matlab_file` when
    :func:`scistack_gui.matlab.registry.load_from_sources` runs.
    """
    logger.info("[config] Folder-scan: walking %s for .py/.m files", root)
    py_files = _walk_source_files(root, ".py")
    packages = _with_own_package(root, [])
    py_files = _without_own_package_files(root, py_files, "folder-scan")
    m_files = _walk_source_files(root, ".m", matlab=True)
    logger.info(
        "[config] Folder-scan found %d .py file(s), %d .m file(s)",
        len(py_files),
        len(m_files),
    )

    from scistack_gui.matlab.parser import matlab_path_entry

    addpath = sorted({matlab_path_entry(p) for p in m_files})

    config = SciStackConfig(
        project_root=root,
        modules=py_files,
        packages=packages,
        matlab_sources=m_files,
        matlab_addpath=addpath,
    )
    logger.info(
        "[config] Folder-scan configuration built for %s: %d modules, "
        "%d MATLAB sources",
        root,
        len(py_files),
        len(m_files),
    )
    return config


# ---------------------------------------------------------------------------
# Writing scistack.toml (GUI Paths popup and every other config edit)
# ---------------------------------------------------------------------------
#
# scistack.toml is the only config file and the GUI owns it; the GUI never
# edits a pyproject.toml (2026-10-08). This is deliberately not a
# general-purpose TOML editor: scistack.toml has no
# [project]/[build-system] noise to preserve, its entire content is keys
# this module already knows about, so every write regenerates the whole
# file from those known keys rather than attempting comment/formatting
# preservation (which would need a TOML round-trip library this codebase
# doesn't otherwise depend on).


def _portable_relpath(rel: Path) -> str:
    """A project-relative path as it should be RECORDED in scistack.toml.

    Forward slashes, always. These keys are the portable ones -- they point
    inside the project, so the same repo opened on another machine must
    resolve them -- and ``str(WindowsPath("src/x.toml"))`` is
    ``src\\x.toml``, which on macOS names a backslashed file in the project
    root rather than ``src/x.toml``. Windows accepts ``/`` natively, so
    POSIX form is correct on both. Readers additionally tolerate the
    backslashed form already committed to existing configs -- see
    ``scifor.project.config.resolve_config_path``.
    """
    return rel.as_posix()


def _write_config(path: Path, section: dict) -> Path:
    """Write the WHOLE config *section* to *path* through scidb's one
    renderer (``scifor.project.config_file``: every key survives, including ones this
    module does not know), after telling undo (``history``) the file is about
    to change. The only way this module writes scistack.toml."""
    from scifor.project import config_file

    history.note_write(path)
    return config_file.write(path, section)


def _resolve_raw_entry(entry: str, project_root: Path) -> Path:
    """A raw ``modules``/``matlab.sources`` entry as an absolute path.

    Same separator handling as everything else read from the config -- the
    Paths popup compares against these, so an entry written on Windows must
    resolve to the same path here that ``load_config`` resolved it to, or
    "remove this path" silently matches nothing."""
    return _config_path(project_root, entry)


def describe_managed_paths(db_path: Path) -> dict:
    """Info the Paths popup needs: the raw (pre-discovery)
    ``modules`` entries currently written to scistack.toml. Empty until the
    first path is added via :func:`add_path`, even if folder-scan discovery
    is already finding files implicitly.

    Also reports ``project_root`` and ``config_path``. Everything here now
    hangs off which folder was resolved as the project, and the answer is
    deliberately NOT derived from the database's location -- so when it is
    wrong (VS Code opened somewhere unexpected), the popup can say which
    folder it settled on instead of just showing an empty list.

    ``managed_path_details`` gives each entry as written, the full path it
    names on THIS machine (a ``{root}/rest`` entry expanded through
    ~/.scistack/machine.toml), or why it names nothing here -- the popup
    shows the full path, not the raw ``{rto}/...`` (user request 2026-10-19).
    """
    from scifor.project.machine import root_name, unresolvable_here

    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    managed_paths: list[str] = []
    if toml_path is not None:
        section = load_config_file(toml_path)
        managed_paths = list(section.get("modules", []))
    details = []
    for entry in managed_paths:
        problem = unresolvable_here(str(entry))
        resolved = None if problem else str(_resolve_raw_entry(str(entry), project_root))
        details.append({
            "entry": entry,
            "root": root_name(str(entry)),
            "resolved": resolved,
            "problem": problem,
        })
    logger.debug("[config] describe_managed_paths: %s", details)
    return {
        "managed_paths": managed_paths,
        "managed_path_details": details,
        "project_root": str(project_root),
        "config_path": str(toml_path) if toml_path is not None else None,
        # [outputs] folder: where relative output paths (figures) are written.
        "output_folder": describe_output_folder(db_path),
    }


def add_path(db_path: Path, new_path: Path) -> Path:
    """Add *new_path* (a directory) to scistack.toml's ``modules`` and
    ``[matlab] sources`` lists, creating the file if none exists yet, and
    return the file that was written.

    On the very first write (no scistack.toml found at all,
    i.e. the project was previously running on pure folder-scan discovery),
    seeds both lists with the project root itself first, so the code that
    was implicitly discovered under folder-scan mode doesn't silently
    disappear the moment an explicit config file exists -- from that point
    on, discovery is exclusively config-driven (see load_config).
    """
    raw_new_path = Path(new_path)
    logger.info("[config] add_path: db_path=%s, new_path=%s", db_path, raw_new_path)
    if not raw_new_path.is_absolute():
        raise ValueError(f"Path must be absolute: {new_path}")
    if not raw_new_path.exists():
        raise FileNotFoundError(f"Path does not exist: {new_path}")
    if not raw_new_path.is_dir():
        raise NotADirectoryError(f"Path is not a directory: {new_path}")

    # Same resolver the READER uses, so `is_first_write` reflects reality.
    # It didn't before: this looked for a config next to the database while
    # the write below went to the project root, so every add believed it was
    # the first, started from an empty section, and silently discarded every
    # path added earlier.
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)

    is_first_write = toml_path is None
    if is_first_write:
        target_path = project_root / "scistack.toml"
        section: dict = {}
        logger.info(
            "[config] add_path: no config found, will create %s", target_path
        )
    else:
        target_path = toml_path
        section = load_config_file(toml_path)

    raw_modules = list(section.get("modules", []))
    matlab_section = dict(section.get("matlab", {}))
    raw_sources = list(matlab_section.get("sources", []))

    if is_first_write:
        _seed_first_write(db_path, project_root, raw_modules, raw_sources, "add_path")

    normalized_new = _normalize(new_path)
    # Under a machine root (~/.scistack/machine.toml), record `{root}/rest`
    # so the shared config resolves on every machine that maps the root.
    from scifor.project.machine import portable_form

    portable = portable_form(normalized_new)
    new_str = portable if portable is not None else str(normalized_new)
    if portable is not None:
        logger.info(
            "[config] add_path: %s is under a machine root; recording %s",
            normalized_new,
            portable,
        )

    # Identity, not spelling: adding \\server\share\x when y:\x is already
    # listed must not append a second entry for the same directory (see
    # _same_path).
    existing_modules_resolved = [
        _resolve_raw_entry(e, project_root) for e in raw_modules
    ]
    if any(_same_path(normalized_new, e) for e in existing_modules_resolved):
        logger.info(
            "[config] add_path: %s is already in modules (possibly under a "
            "different spelling) — not adding again",
            new_str,
        )
    else:
        raw_modules.append(new_str)

    existing_sources_resolved = [
        _resolve_raw_entry(e, project_root) for e in raw_sources
    ]
    if any(_same_path(normalized_new, e) for e in existing_sources_resolved):
        logger.info(
            "[config] add_path: %s is already in matlab.sources (possibly "
            "under a different spelling) — not adding again",
            new_str,
        )
    else:
        raw_sources.append(new_str)

    _write_config(
        target_path,
        {
            **section,
            "modules": raw_modules,
            "matlab": {**section.get("matlab", {}), "sources": raw_sources},
        },
    )
    logger.info("[config] add_path: wrote %s (added %s)", target_path, new_str)
    return target_path


_PACKAGE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")


def add_package(db_path: "Path | None", name: str, *, project: "Path | None" = None) -> Path:
    """List *name* under ``packages`` in scistack.toml (making it a library
    of this project: ``scifor.project.names.library_packages``), creating the file if
    needed. Its import name, not its distribution name. Installing it is the
    user's (SciStack never installs). Returns the file written. *project*
    names the project folder outright (the terminal); otherwise it is
    resolved as everywhere else (``resolve_project_root``)."""
    name = str(name).strip()
    if not _PACKAGE_NAME_RE.fullmatch(name):
        raise ValueError(f"{name!r} is not a Python import name (e.g. gait_tools)")
    project_root = resolve_project_root(project, db_path)
    toml_path = locate_config_at(project_root) or project_root / "scistack.toml"
    section = load_config_file(toml_path) if toml_path.is_file() else {}
    packages = list(section.get("packages", []))
    if name in packages:
        logger.info("[config] add_package: %s already listed in %s", name, toml_path)
        return toml_path
    own = _own_package_dir(project_root)
    if own is not None and own[0] == name:
        raise ValueError(f"{name} is this project's own package, not a library")
    _write_config(toml_path, {**section, "packages": [*packages, name]})
    logger.info("[config] add_package: listed %s in %s", name, toml_path)
    return toml_path


def remove_package(db_path: "Path | None", name: str, *, project: "Path | None" = None) -> Path:
    """Remove *name* from ``packages`` (the library stays installed; its
    seeded pipelines stay on the canvas, reported as orphaned)."""
    project_root = resolve_project_root(project, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(f"No scistack.toml at {project_root}; nothing to remove.")
    section = load_config_file(toml_path)
    packages = list(section.get("packages", []))
    if name not in packages:
        raise ValueError(f"{name} is not listed under packages in {toml_path}")
    _write_config(toml_path, {**section, "packages": [p for p in packages if p != name]})
    logger.info("[config] remove_package: unlisted %s in %s", name, toml_path)
    return toml_path


def remove_path(db_path: Path, path_to_remove: Path) -> Path:
    """Remove *path_to_remove* from scistack.toml's ``modules`` and
    ``[matlab] sources`` lists, and return the file that was written.

    Raises FileNotFoundError if no scistack.toml exists yet (never creates
    a file on remove). Only valid for loose-script projects.
    """
    logger.info(
        "[config] remove_path: db_path=%s, path_to_remove=%s", db_path, path_to_remove
    )
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(
            f"No scistack.toml at {project_root}; nothing to remove."
        )

    section = load_config_file(toml_path)
    project_root = toml_path.parent
    # The entry exactly as written also matches: an entry with an unmapped
    # `{root}` names no directory here, and the popup sends it as written.
    as_written = str(path_to_remove)
    target = _resolve_raw_entry(as_written, project_root)

    def _matches(entry) -> bool:
        if str(entry) == as_written:
            return True
        # Identity, not spelling, so removing a path spelled as a mapped
        # drive also removes the UNC-spelled entry for the same directory
        # (and vice versa) instead of leaving a duplicate behind (see
        # _same_path). An unresolvable entry has no identity here.
        from scifor.project.machine import unresolvable_here

        if unresolvable_here(str(entry)):
            return False
        return _same_path(_resolve_raw_entry(entry, project_root), target)

    raw_modules = [e for e in section.get("modules", []) if not _matches(e)]
    matlab_section = dict(section.get("matlab", {}))
    raw_sources = [e for e in matlab_section.get("sources", []) if not _matches(e)]
    removed = (len(section.get("modules", [])) - len(raw_modules)) + (
        len(matlab_section.get("sources", [])) - len(raw_sources)
    )
    logger.info("[config] remove_path: dropping %d entry/entries for %s", removed, target)

    _write_config(
        toml_path,
        {
            **section,
            "modules": raw_modules,
            "matlab": {**section.get("matlab", {}), "sources": raw_sources},
        },
    )
    logger.info("[config] remove_path: wrote %s (removed %s)", toml_path, target)
    return toml_path


def _seed_first_write(
    db_path: Path,
    project_root: Path,
    raw_modules: list,
    raw_sources: list,
    op: str,
) -> None:
    """Seed a brand-new scistack.toml's ``modules`` and ``matlab.sources``.

    The one owner of first-write seeding for ``add_path``,
    ``set_entities_file`` and ``set_glue_dir`` (*op* only labels the log).
    """
    py_seeds, m_seeds = _first_write_seed_roots(db_path, project_root)
    for seed in py_seeds:
        raw_modules.append(seed)
        logger.info("[config] %s: seeding new scistack.toml modules with %s", op, seed)
    for seed in m_seeds:
        raw_sources.append(seed)
        logger.info(
            "[config] %s: seeding new scistack.toml matlab.sources with %s", op, seed
        )


def _first_write_seed_roots(
    db_path: Path, project_root: Path
) -> tuple[list[str], list[str]]:
    """Directories to seed a brand-new scistack.toml with, as
    ``(modules, matlab_sources)``.

    Creating the first config file switches discovery from folder-scan mode
    (which walks the database's own directory) to config-driven, so the
    database's directory is seeded to keep whatever was implicitly
    discovered. The project root is seeded too, and is usually a *different*
    directory now that it is inferred rather than assumed to be the
    database's -- that is the point of the fix, but it must add a root, not
    silently swap one.

    The database directory is seeded into a list only when it actually holds
    that list's source files (``.py`` for ``modules``, ``.m`` for
    ``matlab.sources``), found by the same walk discovery uses. A data folder
    with no code in it has nothing to keep, and seeding it anyway made every
    later startup warn "directory contains no .py files" (Stroke-R01-Aim1,
    2026-09-25). The project root is always seeded: it is where the user's
    code will go even if none exists yet.

    Identity, not spelling, decides whether those are two roots or one: the
    database is routinely opened by one spelling (a UNC path) while the
    project root arrives as another (a mapped drive) for the SAME directory,
    and seeding both made discovery register every file in the project
    twice. When they are the same directory the PROJECT ROOT spelling wins —
    it is the non-UNC one, and the form the rest of the session already uses
    (entities file, generated MATLAB ``project_root=``, reveal_in_editor).
    """
    db_dir = _normalize(db_path).parent
    root = _normalize(project_root)
    if _same_path(db_dir, root):
        logger.info(
            "[config] database directory %s is the same directory as "
            "the project root %s — seeding once, keeping the project-root "
            "spelling",
            db_dir,
            root,
        )
        return [str(root)], [str(root)]

    has_py = bool(_walk_source_files(db_dir, ".py"))
    has_m = bool(_walk_source_files(db_dir, ".m", matlab=True))
    for label, present in (("modules (.py)", has_py), ("matlab.sources (.m)", has_m)):
        if not present:
            logger.info(
                "[config] Not seeding %s with database directory %s: it holds "
                "no such source files",
                label,
                db_dir,
            )
    py_seeds = ([str(db_dir)] if has_py else []) + [str(root)]
    m_seeds = ([str(db_dir)] if has_m else []) + [str(root)]
    return py_seeds, m_seeds


def _covered_by_modules(target: Path, raw_modules: list, project_root: Path) -> bool:
    """Whether *target* would already be discovered by an existing entry in
    *raw_modules* (an exact file match, or a directory entry it lives
    under). Glob entries are ignored -- worst case we add a redundant
    explicit entry alongside a glob that happens to already match."""
    for entry in raw_modules:
        if any(c in entry for c in ("*", "?", "[")):
            continue
        resolved = _resolve_raw_entry(entry, project_root)
        if resolved == target:
            return True
        if resolved.is_dir() and target.is_relative_to(resolved):
            return True
    return False


def set_entities_file(
    db_path: Path, file_path: "Path | str | None" = None
) -> Path:
    """Set (or auto-create) the TOML entities file, and write the key into
    scistack.toml.

    If *file_path* is ``None``, defaults to
    ``scifor.project.entities_file.default_entities_relpath`` under the project root
    (inside the project's package when it is one, else
    ``src/scistack_entities.toml``), where *project root* is
    :func:`resolve_project_root`'s answer -- **not** the database's own
    directory, which is usually a datasets folder that project files have
    no business being written into. A relative *file_path* resolves against
    that same root, which is what lets the creation wizard pass a bare
    ``"src/scistack_entities.toml"`` without knowing where the root will
    land; an absolute one is used as-is.

    The file is created with :func:`scifor.project.entities_file.initial_text` if it does
    not exist -- including its empty ``variables = []`` key, which has to be
    above the first section header and is fiddly to add correctly later. An
    existing file's contents are never touched. Unlike the ``.py`` entities
    file this replaces, it is **not** added to ``modules``: it is not
    Python, and executing it as a module would fail.
    """
    logger.info("[config] set_entities_file: db_path=%s, file_path=%s", db_path, file_path)
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)

    is_first_write = toml_path is None
    if is_first_write:
        target_path = project_root / "scistack.toml"
        section: dict = {}
        logger.info(
            "[config] set_entities_file: no config found, will create %s", target_path
        )
    else:
        target_path = toml_path
        section = load_config_file(toml_path)

    raw_modules = list(section.get("modules", []))
    matlab_section = dict(section.get("matlab", {}))
    raw_sources = list(matlab_section.get("sources", []))

    if is_first_write:
        _seed_first_write(
            db_path, project_root, raw_modules, raw_sources, "set_entities_file"
        )

    # scidb owns both the default location and the file's initial contents
    # -- it owns the format (CLAUDE.md NOTE 3), so the GUI never hard-codes
    # either.
    from scifor.project.entities_file import default_entities_relpath, initial_text

    if file_path is not None:
        raw_target = Path(file_path)
        entities_file = (
            _normalize(raw_target)
            if raw_target.is_absolute()
            else _normalize(project_root / raw_target)
        )
    else:
        entities_file = _normalize(project_root / default_entities_relpath(project_root))

    if not entities_file.exists():
        entities_file.parent.mkdir(parents=True, exist_ok=True)
        history.note_write(entities_file)
        entities_file.write_text(initial_text(), encoding="utf-8")
        logger.info("[config] set_entities_file: created new file %s", entities_file)
    else:
        logger.info(
            "[config] set_entities_file: %s already exists; leaving its contents "
            "untouched",
            entities_file,
        )

    try:
        entities_file_for_toml: "Path | str" = _portable_relpath(
            entities_file.relative_to(project_root)
        )
    except ValueError:
        entities_file_for_toml = entities_file

    _write_config(
        target_path,
        {
            **section,
            "modules": raw_modules,
            "entities_file": entities_file_for_toml,
            "matlab": {**section.get("matlab", {}), "sources": raw_sources},
        },
    )
    logger.info(
        "[config] set_entities_file: wrote %s (entities_file=%s, toml value=%s)",
        target_path,
        entities_file,
        entities_file_for_toml,
    )
    return entities_file


def set_glue_dir(db_path: Path, dir_path: "Path | str | None" = None) -> Path:
    """Set (or auto-create) the glue-node directory (see :func:`_set_code_dir`)."""
    return _set_code_dir(db_path, "glue_dir", DEFAULT_GLUE_RELPATH, dir_path)


def set_functions_dir(db_path: Path, dir_path: "Path | str | None" = None) -> Path:
    """Set (or auto-create) the directory GUI-created functions are written
    into (``SciStackConfig.functions_dir``; see :func:`_set_code_dir`)."""
    return _set_code_dir(db_path, "functions_dir", DEFAULT_FUNCTIONS_RELPATH, dir_path)


def _set_code_dir(
    db_path: Path, key: str, default_relpath: str, dir_path: "Path | str | None" = None
) -> Path:
    """Set (or auto-create) a GUI code directory (*key*: ``glue_dir`` or
    ``functions_dir``) and write the key into scistack.toml. Returns the
    resolved directory.

    The mirror of :func:`set_entities_file` for the GUI's code surfaces
    (see ``SciStackConfig.glue_dir`` / ``functions_dir``). Same rules: loose-script projects only,
    relative paths resolve against :func:`resolve_project_root`, an existing
    directory is left alone.

    Defaults to ``<project_root>/{default_relpath}``. The directory is
    created empty: one file per glue node or function, written by the GUI's
    code panel, and there is no package ``__init__`` to scaffold because
    discovery walks the directory for ``.py``/``.m`` files rather than
    importing it as a package.
    """
    op = f"set_{key}"
    logger.info("[config] %s: db_path=%s, dir_path=%s", op, db_path, dir_path)
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)

    is_first_write = toml_path is None
    if is_first_write:
        target_path = project_root / "scistack.toml"
        section: dict = {}
        logger.info("[config] %s: no config found, will create %s", op, target_path)
    else:
        target_path = toml_path
        section = load_config_file(toml_path)

    raw_modules = list(section.get("modules", []))
    matlab_section = dict(section.get("matlab", {}))
    raw_sources = list(matlab_section.get("sources", []))

    if is_first_write:
        _seed_first_write(
            db_path, project_root, raw_modules, raw_sources, op
        )

    if dir_path is not None:
        raw_target = Path(dir_path)
        glue_dir = (
            _normalize(raw_target)
            if raw_target.is_absolute()
            else _normalize(project_root / raw_target)
        )
    else:
        glue_dir = _normalize(project_root / default_relpath)

    if not glue_dir.exists():
        glue_dir.mkdir(parents=True, exist_ok=True)
        logger.info("[config] %s: created directory %s", op, glue_dir)
    else:
        logger.info("[config] %s: %s already exists", op, glue_dir)

    try:
        glue_dir_for_toml: "Path | str" = _portable_relpath(
            glue_dir.relative_to(project_root)
        )
    except ValueError:
        glue_dir_for_toml = glue_dir

    _write_config(
        target_path,
        {
            **section,
            "modules": raw_modules,
            key: glue_dir_for_toml,
            "matlab": {**section.get("matlab", {}), "sources": raw_sources},
        },
    )
    logger.info(
        "[config] %s: wrote %s (%s=%s, toml value=%s)",
        op,
        target_path,
        key,
        glue_dir,
        glue_dir_for_toml,
    )
    return glue_dir


def clear_entities_file(db_path: Path) -> Path:
    """Stop pointing at an entities file (loose-script projects only).

    Never deletes the file on disk. Consistent with the project's
    ``feedback_never_delete_mark_hidden`` ethos: "remove" means stop
    pointing at it, never destroy it.

    Written as ``entities_file = ""``, an explicit opt-out, rather than by
    deleting the key: with the key simply gone,
    ``scifor.project.entities_file.resolve_entities_path`` falls back to the conventional
    ``src/scistack_entities.toml``, so clearing a file at that (default,
    overwhelmingly common) location would be a silent no-op. The empty
    string is also honoured by scidb and MATLAB, which the key-deletion form
    never was -- clearing used to leave the file live for everything except
    the GUI.
    """
    logger.info("[config] clear_entities_file: db_path=%s", db_path)
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(
            f"No scistack.toml at {project_root}; nothing to clear."
        )

    section = load_config_file(toml_path)
    _write_config(
        toml_path,
        {
            **section,
            "entities_file": "",
        },
    )
    logger.info(
        '[config] clear_entities_file: wrote %s (entities_file = "", explicit '
        "opt-out; the file itself is untouched)",
        toml_path,
    )
    return toml_path


#: Sentinel for "leave the name alone" in :func:`set_project_alias` — None
#: means "clear it".
_UNCHANGED = object()


def describe_output_folder(db_path: Path) -> dict:
    """The Paths popup's output-folder row: ``{entry, default, resolved,
    problem}``.

    ``entry`` is ``[outputs] folder`` as written (``None`` = unset: figures go
    under ``default``). The meaning is ``scifor.project.outputs``'; this only
    reports it."""
    from scifor.project.machine import unresolvable_here
    from scifor.project.outputs import DEFAULT_PLOT_FOLDER, declared_folder

    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    entry = declared_folder(load_config_file(toml_path)) if toml_path is not None else None
    if entry is None:
        return {
            "entry": None, "default": DEFAULT_PLOT_FOLDER,
            "resolved": str(Path(project_root) / DEFAULT_PLOT_FOLDER), "problem": None,
        }
    problem = unresolvable_here(entry)
    resolved = None if problem else str(_config_path(project_root, entry))
    return {"entry": entry, "default": DEFAULT_PLOT_FOLDER, "resolved": resolved, "problem": problem}


def set_output_folder(db_path: Path, folder: "str | None") -> dict:
    """Set (text) or clear (``None``/blank) ``[outputs] folder`` in scistack.toml.

    Written as given — relative to the project root, absolute, or a machine
    root (``{results}/aim2``) — through the one whole-file writer. A project
    with no config file is refused, like an alias (creating the first file
    switches discovery modes). Returns :func:`describe_output_folder`.
    """
    from scifor.project import outputs as _outputs

    folder = (folder or "").strip() or None
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(
            f"No scistack.toml at {project_root}. Add a code path first, which "
            "creates the project config, then set the output folder."
        )
    section = load_config_file(toml_path)
    table = dict(section.get(_outputs.SECTION) or {})
    if folder is None:
        table.pop(_outputs.FOLDER_KEY, None)
    else:
        from scifor.project.config import is_windows_absolute

        # Portable spelling for a project-relative folder (see _portable_relpath);
        # an absolute one is this machine's and kept as typed.
        absolute = Path(folder).is_absolute() or is_windows_absolute(folder)
        table[_outputs.FOLDER_KEY] = folder if absolute else folder.replace("\\", "/")
    new_section = {**section, _outputs.SECTION: table}
    if not table:
        new_section.pop(_outputs.SECTION, None)
    _write_config(toml_path, new_section)
    logger.info("[config] set_output_folder: [outputs] folder = %r in %s", folder, toml_path)
    return describe_output_folder(db_path)


def set_project_alias(
    db_path: Path,
    thing: str,
    *,
    name: "str | None | object" = _UNCHANGED,
    level: "str | None" = None,
    alias: "str | None" = None,
) -> dict:
    """Set or clear one PROJECT display alias in scistack.toml's ``[aliases]``
    and return the table as written.

    ``name=`` sets (text) or clears (None/"") the thing's own name;
    ``level=`` + ``alias=`` sets or clears one level's alias. The edit itself
    is ``scifor.project.aliases.with_alias`` and the TOML text is
    ``scifor.project.aliases.render_aliases_table``, through this module's whole-file
    writer (``_write_config``), so everything else in the file comes
    back as it was. A project with no config file is refused rather than given
    one (creating the first file switches discovery modes — ``add_path``'s
    job, not an alias's).
    """
    from scifor.project import aliases as _aliases

    logger.info(
        "[config] set_project_alias: thing=%r name=%s level=%r alias=%r",
        thing,
        "(unchanged)" if name is _UNCHANGED else repr(name),
        level,
        alias,
    )
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(
            f"No scistack.toml at {project_root}. Aliases can only be saved to "
            "a project config; set this one for the plot instead."
        )

    section = load_config_file(toml_path)
    edit = {} if name is _UNCHANGED else {"name": name or None}
    table = _aliases.with_alias(section.get("aliases"), thing, level=level, alias=alias, **edit)
    _write_config(
        toml_path,
        {
            **section,
            "aliases": table,
        },
    )
    # The reader caches on mtime; two writes inside one filesystem tick would
    # read as one version. Forget the parse so the next figure sees this one.
    _aliases.clear_cache()
    logger.info(
        "[config] set_project_alias: wrote %s ([aliases] now %s)",
        toml_path,
        _aliases.describe(table) or "empty",
    )
    return table


def set_project_color(
    db_path: Path,
    thing: "str | None",
    *,
    level: "str | None" = None,
    color: "str | None" = None,
) -> dict:
    """Set or clear one PROJECT mark colour in scistack.toml's ``[colors]``
    and return the table as written.

    ``thing=None`` is the single mark colour (``[colors] default``);
    otherwise ``level`` names the level. ``color`` None/"" clears. A colour
    is canonicalised through ``scistackplot.text.colors.parse_color`` (the one
    owner of what a colour may be written as) BEFORE the write, so the file
    only ever holds ``#rrggbb`` from here, and a bad one is refused
    (``ColorError``, a ValueError) with nothing written. The edit is
    ``scifor.project.colors.with_color`` and the text ``scifor.project.colors.render_colors_table``,
    through the whole-file writer. The refusal of
    :func:`set_project_alias` applies: no new config.
    """
    from scifor.project import colors as _colors
    from scistackplot.text.colors import parse_color

    logger.info(
        "[config] set_project_color: thing=%r level=%r color=%r",
        thing,
        level,
        color,
    )
    canonical = parse_color(color) if color else None
    project_root = resolve_project_root(None, db_path)
    toml_path = locate_config_at(project_root)
    if toml_path is None:
        raise FileNotFoundError(
            f"No scistack.toml at {project_root}. Colours can only be saved to "
            "a project config; set this one for the plot instead."
        )

    section = load_config_file(toml_path)
    table = _colors.with_color(section.get("colors"), thing, level=level, color=canonical)
    _write_config(
        toml_path,
        {
            **section,
            "colors": table,
        },
    )
    # Same reason as set_project_alias: forget the mtime-cached parse.
    _colors.clear_cache()
    logger.info(
        "[config] set_project_color: wrote %s ([colors] now %s)",
        toml_path,
        _colors.describe(table) or "empty",
    )
    return table
