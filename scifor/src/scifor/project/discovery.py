"""
Generic package-walking harness for code discovery.

This module knows nothing about scidb-specific concepts (``BaseVariable``,
``Constant``, ``@scistack``-tagged functions, ...) — it only knows how to
import a package and its submodules, capture per-module errors without
aborting, skip test-only modules/files by naming convention, and manage
``sys.path``/``sys.modules`` for repeated scans. Consumers (``scidb.project.discover``,
``scistack_gui.project.registry``) supply their own per-module callback to decide
what "discovery" means for them.
"""

from __future__ import annotations

import ast
import contextlib
import importlib
import importlib.util
import logging
import os
import pkgutil
import re
import sys
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType
from typing import Generic, TypeVar

if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover
    try:
        import tomllib  # type: ignore[no-redef]
    except ModuleNotFoundError:
        import tomli as tomllib  # type: ignore[no-redef]

logger = logging.getLogger(__name__)

T = TypeVar("T")

_PY_TEST_FILE_RE = re.compile(r"^(test_.+|.+_test)\.py$", re.IGNORECASE)
_TEST_DIR_NAMES = {"test", "tests"}


def is_test_path(path: Path | str) -> bool:
    """True if *path* belongs to a test suite by naming convention: any
    directory component (case-insensitive) is ``test``/``tests``, or the
    filename matches a Python test-file convention (``test_*.py`` /
    ``*_test.py``)."""
    p = Path(path)
    if any(part.lower() in _TEST_DIR_NAMES for part in p.parts[:-1]):
        return True
    return bool(_PY_TEST_FILE_RE.match(p.name))


def is_test_modname(modname: str) -> bool:
    """Same rule as :func:`is_test_path`, applied to a dotted module name.

    ``pkgutil.walk_packages`` only ever yields dotted names, not filesystem
    paths, so this mirrors the directory-component and filename checks
    against the name's dot-separated parts.
    """
    parts = modname.split(".")
    last = parts[-1]
    if any(part.lower() in _TEST_DIR_NAMES for part in parts[:-1]):
        return True
    if last.lower() in _TEST_DIR_NAMES:
        return True
    return bool(_PY_TEST_FILE_RE.match(last + ".py"))


def read_project_name(project_root: Path) -> str | None:
    """Return ``project.name`` from ``project_root/pyproject.toml``, or
    None if absent/unparseable."""
    pyproject = project_root / "pyproject.toml"
    if not pyproject.exists():
        return None
    try:
        with open(pyproject, "rb") as f:
            data = tomllib.load(f)
    except Exception:
        logger.warning("Failed to parse %s", pyproject, exc_info=True)
        return None
    name = data.get("project", {}).get("name")
    return name if isinstance(name, str) else None


def own_package_dir(project_root: Path) -> "tuple[str, Path] | None":
    """``(name, project_root/src/<name>)`` when the project is itself a
    package: ``pyproject.toml``'s ``[project].name`` with a ``src/<name>/``
    directory. ``None`` otherwise.

    THE answer to "is this project a package, and where is it?" -- the GUI's
    config loader, ``scidb.project.discover.scan_project``, the default entities
    location and ``scidb.project.init.init_project`` all ask here. Reads packaging
    metadata only, never config (config is scistack.toml).
    """
    project_root = Path(project_root)
    name = read_project_name(project_root)
    if not name:
        return None
    pkg_dir = project_root / "src" / name
    return (name, pkg_dir) if pkg_dir.is_dir() else None


AUTHORED_LIBRARIES_DIR = "libs"
"""Where a project keeps the libraries it AUTHORS (``<root>/libs/<name>/``):
the ones it made with Share as library or Make my own copy
(``.claude/plan-library-fork-chain.md`` R1). Each has the one library layout
``scidb.project.library`` writes (``pyproject.toml``, ``src/<name>/``)."""


def is_library_folder(folder: Path) -> bool:
    """Whether *folder* has the SHAPE of a SciStack library: a
    ``pyproject.toml`` beside ``src/<folder name>/scistack_entities.toml``
    holding a ``[library]`` table (``scidb.project.library.write_library``
    always writes one). THE shape test: library discovery below and the GUI's
    loose-code walk (which must not load a library's files as bare project
    code) both ask here. Reads two small files; runs nothing."""
    from .entities_file import DEFAULT_ENTITIES_FILENAME, LIBRARY

    folder = Path(folder)
    entities = folder / "src" / folder.name / DEFAULT_ENTITIES_FILENAME
    if not (folder / "pyproject.toml").is_file() or not entities.is_file():
        return False
    try:
        data = tomllib.loads(entities.read_text("utf-8"))
    except Exception as e:
        logger.warning("[library-discovery] %s: unreadable %s (%s); not a library", folder, entities, e)
        return False
    return isinstance(data.get(LIBRARY), dict)


def _module_dirs(project_root: Path) -> "list[tuple[str, Path]]":
    """``[(entry as written, folder)]`` for each ``modules`` entry of the
    project's ``scistack.toml`` that is a folder on this machine (globs and
    files are not searched for libraries; an entry whose ``{root}`` this
    machine does not define is skipped, and logged)."""
    from .config import project_config_at, read_scistack_section, resolve_config_path

    config = project_config_at(Path(project_root))
    if config is None:
        return []
    raw = (read_scistack_section(config) or {}).get("modules") or []
    out = []
    for entry in raw if isinstance(raw, list) else []:
        entry = str(entry)
        if any(c in entry for c in ("*", "?", "[")):
            continue
        try:
            folder = resolve_config_path(config.parent, entry)
        except Exception as e:  # an unresolvable {root} on this machine
            logger.debug("[library-discovery] modules entry %r not searched: %s", entry, e)
            continue
        if folder.is_dir():
            out.append((entry, folder))
    return out


def _scan_library_dirs(project_root: Path) -> "tuple[list[tuple[str, Path]], dict[str, list[Path]]]":
    """``(libraries, conflicts)``: see :func:`authored_library_dirs` and
    :func:`library_dir_conflicts`, the two views of this one scan."""
    root = Path(project_root)
    found: dict[str, list[Path]] = {}

    def add(folder: Path, where: str) -> None:
        resolved = folder.resolve()
        places = found.setdefault(folder.name, [])
        if resolved not in places:
            places.append(resolved)
            logger.debug("[library-discovery] %s found at %s (%s)", folder.name, resolved, where)

    libs = root / AUTHORED_LIBRARIES_DIR
    if libs.is_dir():
        for folder in sorted(libs.iterdir(), key=lambda p: p.name):
            # libs/ is the project's own: its layout alone makes a library
            # (folders written before the [library] table was required).
            if folder.is_dir() and (folder / "src" / folder.name).is_dir():
                add(folder, AUTHORED_LIBRARIES_DIR)
    for entry, directory in _module_dirs(root):
        # The entry itself, or a folder directly inside it: where Import
        # unpacks one and where a cut-and-paste puts it. Deeper is not searched.
        for folder in [directory, *sorted(p for p in directory.iterdir() if p.is_dir())]:
            if folder.name != AUTHORED_LIBRARIES_DIR and is_library_folder(folder):
                add(folder, f"modules entry {entry!r}")

    libraries, conflicts = [], {}
    for name in sorted(found):
        places = found[name]
        if len(places) == 1:
            libraries.append((name, places[0]))
        else:
            conflicts[name] = places
            logger.error(
                "[library-discovery] library %s is in %d folders: %s. Neither is used "
                "until one is moved or deleted.",
                name, len(places), ", ".join(str(p) for p in places),
            )
    return libraries, conflicts


def authored_library_dirs(project_root: Path) -> "list[tuple[str, Path]]":
    """``[(name, folder)]`` for every library FOLDER this project uses,
    sorted by name: each folder of ``<root>/libs/`` holding ``src/<name>/``,
    plus every library-shaped folder (:func:`is_library_folder`) that is a
    ``modules`` folder entry or directly inside one.

    THE answer to "where are this project's own (editable) libraries?" --
    naming (``scifor.project.names``), making them importable
    (:func:`ensure_authored_libraries_importable`), the GUI's loose-code walk
    and the authoring service all ask here. A library is found by its folder,
    never by a list: moving ``libs/<name>/`` into a ``modules`` folder is a
    cut and paste. A name found in two folders is in neither result (see
    :func:`library_dir_conflicts`)."""
    return _scan_library_dirs(project_root)[0]


def library_parent_in_scope(project_root: Path, parent: Path) -> bool:
    """Whether a library folder put directly inside *parent* is found
    (:func:`authored_library_dirs`): *parent* is ``<root>/libs`` or a
    ``modules`` folder entry. What Import asks before offering to add
    *parent* to ``modules``."""
    parent = Path(parent).resolve()
    if parent == (Path(project_root) / AUTHORED_LIBRARIES_DIR).resolve():
        return True
    return any(parent == d.resolve() for _, d in _module_dirs(project_root))


def library_dir_conflicts(project_root: Path) -> "dict[str, list[Path]]":
    """``{name: [folders]}`` for each library name found in more than one
    folder. Such a library is not used at all (picking one silently would
    hide which copy runs); the library list reports it."""
    return _scan_library_dirs(project_root)[1]


def ensure_authored_libraries_importable(project_root: Path) -> list[str]:
    """Put each authored library's ``src/`` on ``sys.path`` for the rest of
    the session (what ``pip install -e`` would do), so a project can use the
    libraries it made without installing them. Idempotent; returns the
    directories added by THIS call.

    Deliberately not a :class:`PathInsert` block: a library's code is
    imported lazily long after discovery (``importlib.resources`` reads, the
    MATLAB path lookup, a run), exactly as an installed package is.

    A library whose folder MOVED during the session (a cut and paste, then
    Refresh) is imported from its new place: the ``src/`` this function put
    on ``sys.path`` for it before is taken off, and its cached modules are
    dropped, so nothing keeps reading the old folder."""
    added = []
    for name, folder in authored_library_dirs(project_root):
        src = str((folder / "src").resolve())
        old = _library_src_on_path.get(name)
        if old is not None and old != src:
            if old in sys.path:
                sys.path.remove(old)
            purge_module(name)
            logger.info("[library-discovery] library %s moved: %s -> %s; old modules dropped", name, old, src)
        loaded = sys.modules.get(name)
        loaded_file = getattr(loaded, "__file__", None) if loaded is not None else None
        if loaded_file and not Path(loaded_file).resolve().is_relative_to(src):
            purge_module(name)
            logger.info("[library-discovery] library %s was loaded from %s, not %s; reloading", name, loaded_file, src)
        _library_src_on_path[name] = src
        if src not in sys.path:
            sys.path.insert(0, src)
            added.append(src)
            logger.info("authored library %s importable from %s", name, src)
    if added:
        importlib.invalidate_caches()
    return added


#: ``{library name: the src/ dir ensure_authored_libraries_importable put on
#: sys.path for it}``, so a moved library's old entry can be taken off.
_library_src_on_path: dict[str, str] = {}


@dataclass
class PathInsert:
    """Context manager that inserts a directory onto sys.path.

    Idempotent: does nothing on enter/exit if the directory was already on
    sys.path. Always invalidates import caches on exit so a subsequent
    import sees any newly-visible modules.
    """

    directory: str
    _inserted: bool = False

    def __enter__(self) -> "PathInsert":
        if self.directory not in sys.path:
            sys.path.insert(0, self.directory)
            self._inserted = True
        return self

    def __exit__(self, *exc) -> None:
        if self._inserted:
            try:
                sys.path.remove(self.directory)
            except ValueError:
                pass
        importlib.invalidate_caches()


@dataclass
class PathInsertAll:
    """Insert several directories onto sys.path for the duration of a block.

    Composes :class:`PathInsert` over each directory, so the same
    idempotence and restore-on-exit rules apply per entry. Directories are
    entered in the given order; on exit they unwind in reverse.

    Used when a batch of loose files is imported together and they import
    *each other* by bare module name -- no single directory suffices,
    because a file in a subdirectory may import one from its parent and
    vice versa.
    """

    directories: list[str]
    _stack: contextlib.ExitStack | None = None

    def __enter__(self) -> "PathInsertAll":
        self._stack = contextlib.ExitStack()
        for directory in self.directories:
            self._stack.enter_context(PathInsert(directory))
        return self

    def __exit__(self, *exc) -> None:
        if self._stack is not None:
            self._stack.close()
            self._stack = None


def sibling_import_dirs(paths: list[Path] | list[str]) -> list[str]:
    """Directories that must be on sys.path for *paths* to import each other.

    Returns the distinct, resolved parent directory of every path, sorted
    for determinism. Loose (non-packaged) project files are imported by
    absolute location rather than by package name, so Python has no anchor
    for a bare ``import sibling`` inside them unless the containing
    directories are on sys.path.

    The *union* is deliberate rather than each file's own parent: within one
    discovered file set, imports cross directory boundaries in both
    directions (``src/a.py`` importing ``src/sub/b.py`` and ``src/sub/c.py``
    importing ``src/a.py`` are both common), so every contributing directory
    has to be visible for the whole batch.
    """
    dirs = {str(Path(p).resolve().parent) for p in paths}
    return sorted(dirs)


BENIGN_TOPLEVEL_CALLS = frozenset(
    {
        # Backend / style selection -- the whole point is to run at import.
        # ``mpl`` is listed alongside ``matplotlib`` because the aliased
        # import is at least as common as the full name.
        "matplotlib.use",
        "mpl.use",
        "matplotlib.style.use",
        "style.use",
        "plt.style.use",
        # Logging / warnings configuration.
        "logging.basicConfig",
        "logging.captureWarnings",
        "logging.disable",
        "warnings.filterwarnings",
        "warnings.simplefilter",
        # Library-wide options.
        "pandas.set_option",
        "pd.set_option",
        "numpy.seterr",
        "np.seterr",
        "seaborn.set_theme",
        "seaborn.set_style",
        "seaborn.set_context",
        "seaborn.set_palette",
        "sns.set_theme",
        "sns.set_style",
        "sns.set_context",
        "sns.set_palette",
        "sys.setrecursionlimit",
        # Output-only: emits text and does nothing else. Refusing a file over
        # a stray debug ``print`` would cost every function it defines, and
        # the console noise is already handled -- discovery imports run inside
        # a stdout/stderr redirect that routes this to the debug log.
        "print",
        "pprint",
        "pprint.pprint",
        "stdout.write",
        "stderr.write",
    }
)
"""Top-level calls that are configuration or console output, not work -- see
:func:`find_top_level_side_effects`."""

_LOGGING_METHODS = frozenset(
    {"debug", "info", "warning", "warn", "error", "exception", "critical", "log"}
)
"""Emission methods treated as output-only on any *dotted* callee, so a
module-level ``logger.info("loaded")`` doesn't get a file refused regardless of
what the logger is named (``log``, ``LOGGER``, ``_log``, ...)."""


def _is_benign_call(callee: str, allow: frozenset[str]) -> bool:
    """True if *callee* is configuration or output rather than work."""
    if callee in allow:
        return True
    parts = callee.split(".")
    if ".".join(parts[-2:]) in allow:
        return True
    # Requires a dot, so a locally-defined ``def error(...)`` invoked bare is
    # still flagged -- only attribute calls read as logger emission.
    return len(parts) > 1 and parts[-1] in _LOGGING_METHODS


@dataclass
class TopLevelSideEffect:
    """A module-level call that runs for its side effect on import."""

    lineno: int
    call: str
    """Rendered callee, e.g. ``plot_gait`` or ``fig.savefig``."""
    reason: str = "its result is discarded"

    def describe(self) -> str:
        return f"top-level call {self.call}() at line {self.lineno} ({self.reason})"


def _render_callee(node: ast.expr) -> str:
    """Render a call's callee as a dotted name (``a.b.c``), best-effort.

    Returns ``"<expr>"`` for callees that aren't a plain name/attribute chain
    (e.g. ``funcs[0]()``), which are never allowlisted.
    """
    parts: list[str] = []
    cur: ast.expr | None = node
    while isinstance(cur, ast.Attribute):
        parts.append(cur.attr)
        cur = cur.value
    if isinstance(cur, ast.Name):
        parts.append(cur.id)
        return ".".join(reversed(parts))
    return "<expr>"


_TRY_NODES: tuple[type, ...] = (ast.Try,) + (
    (ast.TryStar,) if hasattr(ast, "TryStar") else ()
)


def _is_main_guard(test: ast.expr) -> bool:
    """True for ``__name__ == "__main__"`` in either operand order."""
    if not (
        isinstance(test, ast.Compare)
        and len(test.ops) == 1
        and isinstance(test.ops[0], ast.Eq)
    ):
        return False
    sides = [test.left, test.comparators[0]]
    has_name = any(isinstance(s, ast.Name) and s.id == "__name__" for s in sides)
    has_main = any(
        isinstance(s, ast.Constant) and s.value == "__main__" for s in sides
    )
    return has_name and has_main


def _module_level_function_names(body: list[ast.stmt]) -> set[str]:
    """Names of functions ``def``'d at module level, including inside
    top-level ``if``/``try``/``for``/``with`` blocks (``try: from fast import f
    except ImportError: def f(...)``), but never inside another ``def`` or
    ``class``."""
    names: set[str] = set()
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names.add(node.name)
        elif isinstance(node, ast.ClassDef):
            continue
        else:
            for field in ("body", "orelse", "finalbody"):
                names |= _module_level_function_names(getattr(node, field, []) or [])
            for handler in getattr(node, "handlers", []) or []:
                names |= _module_level_function_names(handler.body)
    return names


def find_top_level_side_effects(
    source: str, *, allow: frozenset[str] = BENIGN_TOPLEVEL_CALLS
) -> list[TopLevelSideEffect]:
    """Find module-level calls that do the file's own work, in line order.

    Discovery has to *import* a file to read its definitions, which also runs
    every statement in the module body. Importing a file with module-level
    work therefore does that work: renders plots, writes files, hits the
    network.

    Two forms are reported:

    1. **A bare call** -- an ``ast.Expr`` wrapping an ``ast.Call``. The result
       is discarded, so the call exists only for what it does.
    2. **An assignment that calls a function defined in this same file** --
       ``data = plot_gait(sex, age, speed)``.

    Form 2 is why the callee, not the statement shape, is the discriminator.
    ``RATE = Parameter(1, 2, 3)`` and ``data = plot_gait(...)`` are both
    Assign-of-Call and indistinguishable by form; what separates them is that
    ``Parameter`` is *imported* while ``plot_gait`` is ``def``'d right there.
    A file that defines work and then does it is the exact shape this exists
    to catch.

    That also means entity construction needs no allowlist and keeps working
    for entity types that don't exist yet: ``Parameter``, ``PathInput``,
    ``EachOf``, ``Sweep`` and friends are imported names, so they never match.

    Never flagged:

    - ``RATE = Parameter(1, 2, 3)`` -- imported callee; executing it is the
      entire point of discovery.
    - ``logger = logging.getLogger(__name__)``, ``HERE = Path(__file__).parent``
      -- likewise imported, and assignments are *only* flagged for local
      functions precisely so these stay silent without maintenance.
    - Docstrings: ``Expr`` wrapping a ``Constant``, not a ``Call``.
    - ``if __name__ == "__main__": main()`` (either operand order) -- the
      guard's body never runs on import, so it is never descended into.
    - Anything inside a ``def`` or ``class`` body.

    Both forms also apply inside top-level ``for``/``while``/``with``/``if``/
    ``try`` blocks, recursively, because those bodies run on import exactly
    like the module body does. A stats script that loops over conditions
    calling ``df.to_csv(...)`` did its whole analysis during discovery before
    this. A call to a local function in a loop's iterable, a ``while`` test,
    an ``if`` test or a ``with`` context expression is flagged too. The
    ``reason`` names the enclosing block and its line so the refusal tells the
    user where to look.

    ``allow`` suppresses form-1 calls that are configuration or console output
    rather than work (see :data:`BENIGN_TOPLEVEL_CALLS`); a callee matches if
    its rendered dotted name, or that name's last two segments, is in the set,
    or if it is an attribute call naming a logging method.

    Output-only calls are deliberately benign: a stray ``print`` says nothing
    about whether a file does *work*, discovery already imports inside a
    stdout/stderr redirect that routes such output to the debug log, and
    refusing over one would cost every function the file defines.

    Known gaps, all chosen for a low false-positive rate:

    - ``df = pd.read_csv("huge.csv")`` reads a file, but flagging *imported*
      callees in assignments would also flag every ``logging.getLogger`` and
      ``Path(...)`` in the wild -- far too noisy to be useful.
    - Locally-defined *classes* are excluded, so ``CONFIG = Config(a=1)`` for a
      local ``@dataclass`` stays silent. Instantiation is usually cheap;
      functions are where the work lives.

    Raises ``SyntaxError`` if *source* does not parse.
    """
    tree = ast.parse(source)
    local_fns = _module_level_function_names(tree.body)
    found: list[TopLevelSideEffect] = []

    def local_calls_in(expr: ast.expr | None, context: str) -> None:
        if expr is None:
            return
        for sub in ast.walk(expr):
            if not isinstance(sub, ast.Call):
                continue
            callee = _render_callee(sub.func)
            if callee in local_fns:
                found.append(
                    TopLevelSideEffect(
                        lineno=sub.lineno,
                        call=callee,
                        reason="calls a function defined in this file" + context,
                    )
                )

    def scan(body: list[ast.stmt], context: str) -> None:
        for node in body:
            # Form 1: a bare call. The result is thrown away, so the call
            # exists only for what it does.
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
                callee = _render_callee(node.value.func)
                if _is_benign_call(callee, allow):
                    logger.debug(
                        "Allowing benign top-level call %s at line %d",
                        callee,
                        node.lineno,
                    )
                    continue
                found.append(
                    TopLevelSideEffect(
                        lineno=node.lineno,
                        call=callee,
                        reason="its result is discarded" + context,
                    )
                )

            # Form 2: an assignment that calls one of *this file's own*
            # functions. Statement form alone can't separate
            # ``RATE = Parameter(1, 2, 3)`` from ``data = plot_gait(...)`` --
            # both are Assign-of-Call -- so the callee decides.
            elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
                local_calls_in(node.value, context)

            # Compound statements run their bodies on import just like the
            # module body does, so the same two forms apply inside them.
            # ``def``/``class`` bodies don't run on import and are skipped.
            elif isinstance(node, (ast.For, ast.AsyncFor)):
                inner = f", inside a top-level for loop at line {node.lineno}"
                local_calls_in(node.iter, inner)
                scan(node.body, inner)
                scan(node.orelse, inner)
            elif isinstance(node, ast.While):
                inner = f", inside a top-level while loop at line {node.lineno}"
                local_calls_in(node.test, inner)
                scan(node.body, inner)
                scan(node.orelse, inner)
            elif isinstance(node, (ast.With, ast.AsyncWith)):
                inner = f", inside a top-level with block at line {node.lineno}"
                for item in node.items:
                    local_calls_in(item.context_expr, inner)
                scan(node.body, inner)
            elif isinstance(node, ast.If):
                if _is_main_guard(node.test):
                    # The whole point of the guard: never runs on import. Its
                    # ``else`` does, though.
                    scan(node.orelse, context)
                    continue
                inner = f", inside a top-level if block at line {node.lineno}"
                local_calls_in(node.test, inner)
                scan(node.body, inner)
                scan(node.orelse, inner)
            elif isinstance(node, _TRY_NODES):
                inner = f", inside a top-level try block at line {node.lineno}"
                scan(node.body, inner)
                for handler in node.handlers:
                    scan(handler.body, inner)
                scan(node.orelse, inner)
                scan(node.finalbody, inner)

    scan(tree.body, "")

    # ast.walk is unordered, and a nested call (``x = f(f(1))``) can report
    # the same site twice.
    seen: set[tuple[int, str]] = set()
    unique: list[TopLevelSideEffect] = []
    for effect in found:
        key = (effect.lineno, effect.call)
        if key not in seen:
            seen.add(key)
            unique.append(effect)
    unique.sort(key=lambda e: (e.lineno, e.call))
    return unique


@contextlib.contextmanager
def headless_matplotlib():
    """Force a non-interactive matplotlib backend for the duration of a block.

    Discovery imports user code, and a plotting script that builds figures at
    module level will otherwise try to open a GUI window on whatever backend
    matplotlib picked -- slow, and on some platforms it steals focus or hangs
    a headless server.

    Sets ``MPLBACKEND=Agg`` so a matplotlib imported *during* the block picks
    Agg, and additionally switches an already-imported matplotlib, restoring
    its previous backend on exit. Never imports matplotlib itself -- projects
    that don't use it pay nothing and it stays an optional dependency.

    This does not stop ``savefig`` or other file writes; it only removes the
    interactive-backend hazard. Refusing to execute side-effecting files at all
    is :func:`find_top_level_side_effects`' job.

    Note: a matplotlib first imported *inside* the block stays on Agg
    afterward -- there was no prior backend to restore, and Agg is the correct
    steady state for a server process.
    """
    prev_env = os.environ.get("MPLBACKEND")
    os.environ["MPLBACKEND"] = "Agg"

    mpl = sys.modules.get("matplotlib")
    prev_backend: str | None = None
    if mpl is not None:
        try:
            current = mpl.get_backend()
            if current.lower() != "agg":
                mpl.use("Agg", force=True)
                prev_backend = current
                logger.debug("Switched matplotlib backend %s -> Agg", current)
        except Exception:
            logger.debug("Could not switch matplotlib backend", exc_info=True)

    try:
        yield
    finally:
        if prev_env is None:
            os.environ.pop("MPLBACKEND", None)
        else:
            os.environ["MPLBACKEND"] = prev_env
        if prev_backend is not None:
            try:
                mpl.use(prev_backend, force=True)
                logger.debug("Restored matplotlib backend -> %s", prev_backend)
            except Exception:
                logger.debug("Could not restore matplotlib backend", exc_info=True)


def purge_module(package_name: str) -> None:
    """Remove a package and all its submodules from ``sys.modules``.

    Needed so that two successive scans of projects that happen to share a
    package name don't return stale cached modules — a rescan should pick
    up any edits made since the last one.
    """
    prefix = package_name + "."
    to_drop = [
        name for name in sys.modules if name == package_name or name.startswith(prefix)
    ]
    for name in to_drop:
        sys.modules.pop(name, None)


def modules_loaded_from(paths: list[Path]) -> list[str]:
    """Names in ``sys.modules`` whose source is one of *paths*.

    Loose project files are executed by location and never enter
    ``sys.modules`` themselves, so a hit means ANOTHER file imported this one
    by name (``from helper import f``) and holds that copy.
    """
    wanted = {
        os.path.normcase(str(spelling)) for p in paths for spelling in (p, Path(p).resolve())
    }
    found = []
    for name, mod in list(sys.modules.items()):
        # __dict__, not getattr: a lazy module would import itself to answer.
        file = getattr(mod, "__dict__", {}).get("__file__")
        if name != "__main__" and isinstance(file, str) and os.path.normcase(file) in wanted:
            found.append(name)
    return found


def purge_modules_from(paths: list[Path]) -> list[str]:
    """Forget every by-name import of *paths*, so the next ``import`` reads
    the file again. Returns the names dropped.

    Without this a re-scan re-executes an importing file but hands it the
    cached old copy of what it imports.
    """
    dropped = modules_loaded_from(paths)
    for name in dropped:
        mod = sys.modules.pop(name, None)
        # `from pkg import mod` reads the parent's attribute before sys.modules.
        parent, _, child = name.rpartition(".")
        owner = sys.modules.get(parent) if parent else None
        if owner is not None and vars(owner).get(child) is mod:
            delattr(owner, child)
    if dropped:
        logger.info("[discovery] dropped cached import(s) of project files: %s", sorted(dropped))
    return dropped


@dataclass
class ModuleWalkError:
    """Import (or callback) failure for a single module; the walk continues."""

    module_name: str
    traceback: str


@dataclass
class WalkResult(Generic[T]):
    """Result of :func:`walk_package`."""

    package_name: str
    per_module: list[tuple[str, T]] = field(default_factory=list)
    errors: list[ModuleWalkError] = field(default_factory=list)


def walk_package(
    package_name: str, on_module: Callable[[ModuleType], T]
) -> WalkResult[T]:
    """
    Import ``package_name`` and all its submodules, calling ``on_module`` on
    each importable, non-test module.

    ``on_module`` may return a value (recorded per-module in the result) or
    mutate external state and return None — either way its return value is
    stored alongside the module's dotted name. Import failures and
    exceptions raised by ``on_module`` are both captured as
    :class:`ModuleWalkError` entries; the walk never aborts on a single bad
    module. If the top-level package itself cannot be imported, the result
    contains a single error entry and no modules.

    Callers that need output suppression around imports (e.g. a discovered
    file with stray top-level ``print()`` calls) should wrap the entire
    call in their own redirect, since that only needs to be scoped for the
    duration of this call, not per-import.
    """
    result: WalkResult[T] = WalkResult(package_name=package_name)

    try:
        pkg = importlib.import_module(package_name)
    except Exception:
        logger.debug(
            "Failed to import top-level package %s", package_name, exc_info=True
        )
        result.errors.append(
            ModuleWalkError(module_name=package_name, traceback=traceback.format_exc())
        )
        return result

    try:
        result.per_module.append((package_name, on_module(pkg)))
    except Exception:
        logger.exception("on_module failed for %s", package_name)
        result.errors.append(
            ModuleWalkError(module_name=package_name, traceback=traceback.format_exc())
        )

    pkg_path = getattr(pkg, "__path__", None)
    if pkg_path is None:
        return result

    for _importer, modname, _ispkg in pkgutil.walk_packages(
        pkg_path, prefix=package_name + "."
    ):
        if is_test_modname(modname):
            logger.debug("Skipping test module during discovery: %s", modname)
            continue

        try:
            submod = importlib.import_module(modname)
        except Exception:
            logger.debug("Failed to import submodule %s", modname, exc_info=True)
            result.errors.append(
                ModuleWalkError(module_name=modname, traceback=traceback.format_exc())
            )
            continue

        try:
            result.per_module.append((modname, on_module(submod)))
        except Exception:
            logger.exception("on_module failed for %s", modname)
            result.errors.append(
                ModuleWalkError(module_name=modname, traceback=traceback.format_exc())
            )

    return result
