"""
A SciStack LIBRARY: what an installed package offers beyond its code
(portability Stage 10, ``.claude/plan-portability.md``; decision records
D-2026-10-08-10/11).

A library is an ordinary Python package listed under ``packages`` in the
project's ``scistack.toml`` (``scifor.project.names.library_packages``). Inside it::

    <lib>/
        __init__.py, *.py            Python functions        -> named lib.fn
        scistack_entities.toml       its Variables, plus [library] schema_keys
        pipelines/<name>.json        one shared pipeline per file (below)
        matlab/+<lib>/*.m            MATLAB functions        -> named lib.fn

This module is the one owner of that layout and of the PIPELINE DOCUMENT
format, and reads an installed library without importing anything but the
package itself (``importlib.resources``) and without constructing its
Variables (``scifor.project.entities_file.parse_library_table``).

The pipeline document is language-neutral: a canvas, as the GUI's
``canvas_snapshot`` captures it, plus the pipelines it spans. Python,
MATLAB and mixed submodules ship the same way. It carries no location
selections: a library never names a project's subjects. The project picks
its locations and schema when it PLACES the pipeline (the placement
binding's ``iterate`` / ``key_map``).

``definition_hash`` is what the GUI compares at load to decide whether a
seeded library pipeline must be re-synced.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from scistacklog import Log

PIPELINES_DIR = "pipelines"
MATLAB_DIR = "matlab"
DOCUMENT_FORMAT = "scistack-library-pipeline"
#: Bumped on any incompatible change; a mismatch is refused (beta: no migration).
DOCUMENT_VERSION = 1


class LibraryError(ValueError):
    """A library document that cannot be read, with the reason."""


@dataclass
class LibraryPipeline:
    library: str
    name: str
    document: dict
    definition_hash: str


@dataclass
class LibraryInfo:
    name: str
    #: ``[library] schema_keys``, or ``None`` when the library declares none.
    schema_keys: "list[str] | None" = None
    pipelines: list[LibraryPipeline] = field(default_factory=list)
    #: The folder to put on the MATLAB path (holds ``+<lib>/``), or ``None``.
    matlab_dir: "Path | None" = None
    #: Parameters its pipelines need, with DEFAULT values (never registered).
    parameter_defaults: dict = field(default_factory=dict)
    #: PathInputs its pipelines need, with DEFAULT templates (never registered).
    path_input_defaults: dict = field(default_factory=dict)
    #: The Variables its entities file declares.
    variables: list[str] = field(default_factory=list)
    #: ``[library] derived_from``: the libraries it was copied from, newest
    #: first (A8: where it came from, never who).
    derived_from: list[str] = field(default_factory=list)
    #: Its distribution's requirements, as written (:func:`library_dependencies`).
    dependencies: list[str] = field(default_factory=list)
    #: The package folder (``.../src/<lib>/``), when it is a plain folder.
    package_dir: "Path | None" = None
    errors: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# The pipeline document
# ---------------------------------------------------------------------------


def make_document(name: str, root: str, pipelines: list[dict], canvas: dict) -> dict:
    """A pipeline document: *root* is the shared pipeline's id inside the
    document, *pipelines* every pipeline the canvas spans
    (``[{"pipeline_id", "name"}]``, the root and its nested submodules), and
    *canvas* a ``canvas_snapshot.CanvasSnapshot.to_dict()``."""
    doc = {
        "format": DOCUMENT_FORMAT,
        "format_version": DOCUMENT_VERSION,
        "name": name,
        "root": root,
        "pipelines": [{"pipeline_id": p["pipeline_id"], "name": p["name"]} for p in pipelines],
        "canvas": canvas,
    }
    problems = validate_document(doc)
    if problems:
        raise LibraryError(f"pipeline document {name!r}: {'; '.join(problems)}")
    return doc


def validate_document(doc: dict) -> list[str]:
    """What is wrong with *doc*, or ``[]``."""
    if not isinstance(doc, dict):
        return ["not a JSON object"]
    problems = []
    if doc.get("format") != DOCUMENT_FORMAT:
        problems.append(f"format is {doc.get('format')!r}, expected {DOCUMENT_FORMAT!r}")
    if doc.get("format_version") != DOCUMENT_VERSION:
        problems.append(
            f"format_version {doc.get('format_version')!r}; this SciStack reads "
            f"{DOCUMENT_VERSION} (re-share the library with an up-to-date SciStack)"
        )
    if not isinstance(doc.get("name"), str) or not doc.get("name"):
        problems.append("no name")
    ids = [p.get("pipeline_id") for p in doc.get("pipelines") or [] if isinstance(p, dict)]
    if doc.get("root") not in ids:
        problems.append(f"root {doc.get('root')!r} is not among its pipelines {ids}")
    if not isinstance(doc.get("canvas"), dict):
        problems.append("no canvas")
    return problems


def document_bytes(doc: dict) -> bytes:
    """The canonical file contents (sorted keys, so the hash is stable)."""
    return (json.dumps(doc, indent=2, sort_keys=True) + "\n").encode("utf-8")


def definition_hash(doc: dict) -> str:
    """SHA-256 of the canonical document."""
    return hashlib.sha256(json.dumps(doc, sort_keys=True).encode("utf-8")).hexdigest()


def read_document(data: bytes, where: str) -> dict:
    try:
        doc = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise LibraryError(f"{where}: not JSON ({e})") from e
    problems = validate_document(doc)
    if problems:
        raise LibraryError(f"{where}: {'; '.join(problems)}")
    return doc


# ---------------------------------------------------------------------------
# Reading an installed library
# ---------------------------------------------------------------------------


def matlab_dir(package: str) -> "Path | None":
    """*package*'s ``matlab/`` folder (the one to put on MATLAB's path; it
    holds ``+<lib>/``), or ``None``. Located with ``find_spec``, which does
    NOT run the package: the GUI's config loader asks before any code is
    imported."""
    import importlib.util

    try:
        spec = importlib.util.find_spec(package)
    except (ImportError, ValueError) as e:
        Log.debug(f"[library] {package}: no spec ({e})")
        return None
    for location in (spec.submodule_search_locations or []) if spec else []:
        candidate = Path(location) / MATLAB_DIR
        if candidate.is_dir():
            return candidate
    return None


def _defaults(data: dict) -> "tuple[dict, dict]":
    """The raw Parameter values and PathInput templates a library's entities
    file declares -- read as DATA, never constructed (they are defaults a
    project may copy, portability Stage 10b)."""
    from scifor.project.entities_file import PARAMETERS, PATH_INPUTS

    params = {}
    for name, raw in (data.get(PARAMETERS) or {}).items():
        params[name] = list(raw) if isinstance(raw, list) else [raw]
    pis = {}
    for name, raw in (data.get(PATH_INPUTS) or {}).items():
        arms = raw if isinstance(raw, list) else [raw]
        pis[name] = [a if isinstance(a, str) else str(a.get("template", "")) for a in arms]
    return params, pis


def read_library(package: str) -> LibraryInfo:
    """Everything *package* offers as a library. A broken document or table
    is recorded in ``errors`` and skipped, never raised: one bad file must
    not hide the rest of the library."""
    import importlib.resources

    from scifor.project.entities_file import DEFAULT_ENTITIES_FILENAME, parse_derived_from, parse_library_table

    info = LibraryInfo(name=package)
    try:
        top = importlib.resources.files(package)
    except (ModuleNotFoundError, TypeError) as e:
        info.errors.append(f"{package} is not importable: {e}")
        Log.warn(f"[library] {package}: not importable ({e})")
        return info

    entities = top / DEFAULT_ENTITIES_FILENAME
    if entities.is_file():
        try:
            import tomllib
        except ModuleNotFoundError:  # pragma: no cover - Python 3.10
            import tomli as tomllib
        try:
            data = tomllib.loads(entities.read_text("utf-8"))
            keys, errors = parse_library_table(data)
            info.schema_keys = keys
            info.parameter_defaults, info.path_input_defaults = _defaults(data)
            info.variables = [v for v in data.get("variables") or [] if isinstance(v, str)]
            info.derived_from = parse_derived_from(data)[0]
            info.errors += [f"{DEFAULT_ENTITIES_FILENAME}: {e}" for e in errors]
        except Exception as e:  # invalid TOML: reported, never fatal
            info.errors.append(f"{DEFAULT_ENTITIES_FILENAME}: {e}")

    folder = top / PIPELINES_DIR
    if folder.is_dir():
        for entry in sorted(folder.iterdir(), key=lambda p: p.name):
            if not entry.name.endswith(".json"):
                continue
            where = f"{package}/{PIPELINES_DIR}/{entry.name}"
            try:
                doc = read_document(entry.read_bytes(), where)
            except LibraryError as e:
                info.errors.append(str(e))
                continue
            info.pipelines.append(
                LibraryPipeline(package, doc["name"], doc, definition_hash(doc))
            )
        names = [p.name for p in info.pipelines]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            info.errors.append(f"pipeline name(s) shipped twice: {dupes}; only the first is used")
            seen: set[str] = set()
            info.pipelines = [p for p in info.pipelines if not (p.name in seen or seen.add(p.name))]

    info.matlab_dir = matlab_dir(package)
    try:
        folder = Path(str(top))
        info.package_dir = folder if folder.is_dir() else None
    except (TypeError, ValueError):  # a zip / namespace reader
        info.package_dir = None
    info.dependencies = library_dependencies(package, info.package_dir)

    Log.info(
        f"[library] {package}: schema {info.schema_keys}, "
        f"{len(info.pipelines)} pipeline(s) {[p.name for p in info.pipelines]}, "
        f"MATLAB {'yes' if info.matlab_dir else 'no'}, derived from "
        f"{info.derived_from or '-'}, deps {info.dependencies or '-'}, "
        f"{len(info.errors)} error(s)"
    )
    for e in info.errors:
        Log.warn(f"[library] {package}: {e}")
    return info


def _requirement_name(requirement: str) -> str:
    """The distribution name a requirement string names
    (``"numpy>=1.24"`` -> ``"numpy"``)."""
    import re

    m = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)", requirement)
    return m.group(1) if m else requirement.strip()


def library_dependencies(package: str, package_dir: "Path | None" = None) -> list[str]:
    """The requirements of *package*'s distribution, as written: from the
    ``pyproject.toml`` two levels above its folder (the one library layout,
    ``<folder>/src/<lib>/``) when that file names *package*, else from the
    installed distribution's metadata. ``[]`` when neither is found."""
    if package_dir is not None:
        project = _read_pyproject(Path(package_dir).parent.parent)
        if project.get("name") == package:
            return [str(d) for d in project.get("dependencies") or []]
    import importlib.metadata

    try:
        return list(importlib.metadata.requires(package) or [])
    except importlib.metadata.PackageNotFoundError:
        return []


# ---------------------------------------------------------------------------
# Writing a library (Share as library / Make my own copy; plan-library-fork-chain O5)
# ---------------------------------------------------------------------------

_LIB_PYPROJECT = """\
[project]
name = "{name}"
version = "{version}"
description = "A SciStack library: shared pipelines and the code they run."
requires-python = ">=3.10"
dependencies = [
{dependencies}]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/{name}"]
"""

#: First line of the ``__init__.py`` this module generates; a file that
#: starts with it is ours to regenerate whole.
_INIT_MARKER = "# Generated by SciStack (scidb.project.library)."
#: Starts the re-export block (A9: ``from <lib> import fn``). Lines after it
#: are regenerated; anything before it in a hand-written ``__init__.py`` is kept.
_REEXPORT_MARKER = "# --- re-exports: `from {name} import fn` (rewritten on every share) ---"
_REEXPORT_PREFIX = "# --- re-exports:"

_LIB_INIT = '''{marker}
"""{name}: a SciStack library.

Its shared pipelines are in pipelines/ (one document each), its Variables
and the Parameters / PathInputs its pipelines need (with defaults) in
scistack_entities.toml, and its MATLAB functions, if any, in
matlab/+{name}/. List it under `packages` in a project's scistack.toml to
use it there.
"""
'''


@dataclass
class CreateReport:
    root: Path
    package: str
    created: list[Path] = field(default_factory=list)
    #: Files an ``"update"`` write replaced (documents, declarations, ...).
    updated: list[Path] = field(default_factory=list)


def entities_text(
    variables: list[str],
    parameters: "dict[str, list]",
    path_inputs: "dict[str, list[str]]",
    schema_keys: "list[str] | None",
    derived_from: "list[str]" = (),
) -> str:
    """A library's entities file: its Variables, the Parameters / PathInputs
    its pipelines need WITH DEFAULTS (never registered into a project:
    portability Stage 5), and the ``[library]`` table: schema keys, and
    ``derived_from`` (A8: the libraries it was copied from, newest first).
    PathInputs carry templates only -- a root folder is one project's data
    layout."""
    from scifor.project.entities_file import (
        LIBRARY,
        PARAMETERS,
        PATH_INPUTS,
        VARIABLES,
        render_parameter_value,
        render_path_input_value,
        render_value,
    )

    lines = [
        "# Declared by a SciStack library. Parameters and PathInputs here are",
        "# DEFAULTS a project may copy into its own entities file; they are",
        "# never registered into a project from here.",
        f"{VARIABLES} = {render_value(sorted(set(variables)))}",
        "",
        f"[{PARAMETERS}]",
    ]
    for name in sorted(parameters):
        lines.append(f"{name} = {render_parameter_value(list(parameters[name]))}")
    lines += ["", f"[{PATH_INPUTS}]"]
    for name in sorted(path_inputs):
        templates = list(path_inputs[name]) or [""]
        lines.append(
            f"{name} = "
            + render_path_input_value(templates[0], None, [{"template": t} for t in templates[1:]])
        )
    lines += ["", f"[{LIBRARY}]"]
    if schema_keys:
        lines.append(f"schema_keys = {render_value(list(schema_keys))}")
    if derived_from:
        lines.append(f"derived_from = {render_value(list(derived_from))}")
    return "\n".join(lines) + "\n"


def init_text(name: str, reexports: "dict[str, str]", existing: "str | None" = None) -> str:
    """The package's ``__init__.py`` (A9): a docstring, then one
    ``from .<module> import <fn>`` per pipeline function, so a code user
    writes ``from <lib> import fn``. Relative: the file never names the
    package, so it survives a copy under a new name.

    *existing* is the current text: one this module generated is
    regenerated whole; a hand-written one keeps everything above the
    re-export block."""
    if existing is None or existing.startswith(_INIT_MARKER):
        head = _LIB_INIT.format(marker=_INIT_MARKER, name=name)
    else:
        head = existing.split(_REEXPORT_PREFIX)[0].rstrip("\n") + "\n\n"
    lines = [head.rstrip("\n"), "", _REEXPORT_MARKER.format(name=name)]
    for fn, module in sorted(reexports.items()):
        lines.append(f"from .{module} import {fn}  # noqa: F401")
    return "\n".join(lines) + "\n"


def reexports_of(init: str) -> "dict[str, str]":
    """``{fn: module}`` from the re-export block of an ``__init__.py`` this
    module wrote (``{}`` when it has none)."""
    import re

    block = init.split(_REEXPORT_PREFIX, 1)
    if len(block) < 2:
        return {}
    return {
        m.group(2): m.group(1)
        for m in re.finditer(r"^from \.([\w.]+) import (\w+)", block[1], re.M)
    }


def write_library(
    dest: "Path | str",
    name: str,
    *,
    files: "dict[str, bytes]",
    documents: "list[dict]",
    variables: "list[str]" = (),
    parameters: "dict[str, list] | None" = None,
    path_inputs: "dict[str, list[str]] | None" = None,
    schema_keys: "list[str] | None" = None,
    dependencies: "list[str]" = (),
    derived_from: "list[str]" = (),
    reexports: "dict[str, str] | None" = None,
    existing: str = "create",
    version: str = "0.1.0",
) -> CreateReport:
    """Write library *name* at *dest* -- the one owner of its layout.

    *files* are the package's code, keyed by path INSIDE the package
    (``"filters.py"``, ``"matlab/+lib/lowpass.m"``); *documents* the pipeline
    documents (:func:`make_document`); *reexports* ``{fn: module}`` for the
    generated ``__init__.py`` (A9). An ``__init__.py`` in *files* that this
    module did not generate keeps its own text above the re-export block.

    ``existing="create"`` refuses a non-empty *dest* (never overwrites).
    ``existing="update"`` (publishing to a library the project authors)
    requires the library to be there: *files* are ADDED -- one that would
    replace a file with different content is refused, so a code edit made in
    the library is never lost -- *documents* replace their pipelines, and
    the declarations, dependencies and re-exports are MERGED with what the
    library has; the pyproject keeps its version. An invalid *name* or a
    path that would leave the package is refused in both modes. Nothing is
    written when anything is refused."""
    from scifor.project.entities_file import DEFAULT_ENTITIES_FILENAME
    from scidb.project.init import validate_project_name

    if existing not in ("create", "update"):
        raise ValueError(f"existing must be 'create' or 'update', not {existing!r}")
    validate_project_name(name)
    dest = Path(dest).resolve()
    pkg = dest / "src" / name
    if existing == "create" and dest.exists() and any(dest.iterdir()):
        raise LibraryError(f"{dest} is not empty; choose a new or empty folder")
    if existing == "update" and not pkg.is_dir():
        raise LibraryError(f"{pkg} does not exist; there is no library {name!r} to update")
    for doc in documents:
        problems = validate_document(doc)
        if problems:
            raise LibraryError(f"pipeline document {doc.get('name')!r}: {'; '.join(problems)}")
    names = [d["name"] for d in documents]
    if len(set(names)) != len(names):
        raise LibraryError(f"two pipeline documents share a name: {names}")
    for rel in files:
        parts = rel.replace("\\", "/").split("/")
        if rel.startswith("/") or ".." in parts or (len(rel) > 1 and rel[1] == ":"):
            raise LibraryError(f"unsafe path for a library file: {rel!r}")

    variables = set(variables)
    parameters = dict(parameters or {})
    path_inputs = dict(path_inputs or {})
    dependencies = set(dependencies)
    derived = list(derived_from)
    exports = dict(reexports or {})
    given_init = files.get("__init__.py")
    init_existing = given_init.decode("utf-8") if given_init is not None else None
    if existing == "update":
        clashes = sorted(
            rel
            for rel, data in files.items()
            if rel != "__init__.py" and (pkg / rel).is_file() and (pkg / rel).read_bytes() != data
        )
        if clashes:
            raise LibraryError(
                f"{name} already has {clashes} with different content; nothing was "
                "written (rename the module in the project, or edit it in the library)"
            )
        old = _read_folder_declarations(pkg)
        variables |= set(old["variables"])
        parameters = {**old["parameters"], **parameters}
        path_inputs = {**old["path_inputs"], **path_inputs}
        schema_keys = schema_keys or old["schema_keys"]
        derived = derived or old["derived_from"]
        old_project = _read_pyproject(dest)
        dependencies |= {str(d) for d in old_project.get("dependencies") or []}
        version = str(old_project.get("version") or version)
        if (pkg / "__init__.py").is_file():
            init_existing = (pkg / "__init__.py").read_text("utf-8")
            exports = {**reexports_of(init_existing), **exports}

    report = CreateReport(root=dest, package=name)

    def write(path: Path, data: bytes) -> None:
        if path.exists() and path.read_bytes() == data:
            return
        (report.updated if path.exists() else report.created).append(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    deps = "".join(f'    "{d}",\n' for d in sorted(dependencies))
    write(dest / "pyproject.toml",
          _LIB_PYPROJECT.format(name=name, version=version, dependencies=deps).encode())
    for rel, data in sorted(files.items()):
        if rel != "__init__.py":
            write(pkg / rel, data)
    write(pkg / "__init__.py", init_text(name, exports, init_existing).encode())
    for doc in documents:
        write(pkg / PIPELINES_DIR / f"{doc['name']}.json", document_bytes(doc))
    write(
        pkg / DEFAULT_ENTITIES_FILENAME,
        entities_text(sorted(variables), parameters, path_inputs, schema_keys, derived).encode(),
    )
    Log.info(
        f"[library] write_library {name} ({existing}) at {dest}: "
        f"{len(report.created)} file(s) created, {len(report.updated)} updated, "
        f"{len(documents)} pipeline(s) {names}, {len(variables)} variable(s), "
        f"{len(parameters)} parameter default(s), {len(path_inputs)} PathInput "
        f"default(s), deps {sorted(dependencies)}, derived from {derived or '-'}, "
        f"re-exports {sorted(exports)}"
    )
    return report


def create_library(dest: "Path | str", name: str, **kwargs) -> CreateReport:
    """:func:`write_library` in its ``"create"`` mode."""
    return write_library(dest, name, existing="create", **kwargs)


def _read_pyproject(dest: Path) -> dict:
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python 3.10
        import tomli as tomllib
    path = Path(dest) / "pyproject.toml"
    if not path.is_file():
        return {}
    return tomllib.loads(path.read_text("utf-8")).get("project") or {}


def _read_folder_declarations(pkg: Path) -> dict:
    """The declarations a library FOLDER's entities file holds, read as data
    by path (like :func:`read_library`): the update mode must not depend on
    what this process happens to have imported."""
    from scifor.project.entities_file import DEFAULT_ENTITIES_FILENAME, parse_derived_from, parse_library_table

    out = {"variables": [], "parameters": {}, "path_inputs": {}, "schema_keys": None,
           "derived_from": []}
    path = Path(pkg) / DEFAULT_ENTITIES_FILENAME
    if not path.is_file():
        return out
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python 3.10
        import tomli as tomllib
    data = tomllib.loads(path.read_text("utf-8"))
    out["variables"] = [v for v in data.get("variables") or [] if isinstance(v, str)]
    out["parameters"], out["path_inputs"] = _defaults(data)
    out["schema_keys"] = parse_library_table(data)[0]
    out["derived_from"] = parse_derived_from(data)[0]
    return out


# ---------------------------------------------------------------------------
# The .scimodule file: one library FOLDER, zipped (Export / Import)
# ---------------------------------------------------------------------------
#
# A .scimodule is the library folder itself -- ``pyproject.toml`` and
# ``src/<lib>/`` byte for byte -- in the archive format scidb.project.archive
# owns (manifest + per-file SHA-256), under the one section "library". Not a
# wheel: a wheel has no pyproject.toml and no src/ layout, so unzipping one
# does not give back a folder you can edit and share on. Import unzips it into
# a folder the user picks; from then on it is an ordinary library folder
# (scifor.project.discovery.is_library_folder), found where it lies.

SCIMODULE_EXTENSION = ".scimodule"
SCIMODULE_FORMAT = "scimodule"
#: Bumped on any incompatible change; a mismatch is refused (beta: no migration).
SCIMODULE_FORMAT_VERSION = 1
_SCIMODULE_SECTION = "library"
#: Written into an imported folder: where it came from, and each file's hash
#: as imported (what "changed since import" compares against). Never packed:
#: it describes THIS copy, not the library.
ORIGIN_FILE = ".scimodule-origin.json"
#: Build and editor leftovers that are not the library.
_PACK_SKIP_DIRS = frozenset({
    "dist", "build", "__pycache__", ".git", ".venv", "venv", ".pytest_cache",
    ".mypy_cache", ".ruff_cache", ".ipynb_checkpoints", ".idea", ".vscode",
})
_PACK_SKIP_FILES = frozenset({ORIGIN_FILE, ".DS_Store", "Thumbs.db"})


@dataclass
class PackReport:
    path: Path
    library: str
    version: str
    files: list[str]
    bytes: int
    sha256: str

    def to_dict(self) -> dict:
        d = asdict(self)
        d["path"] = str(self.path)
        return d


@dataclass
class UnpackReport:
    folder: Path
    library: str
    version: str
    files: list[str]
    source: str
    derived_from: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["folder"] = str(self.folder)
        return d


def library_folder_files(folder: "Path | str") -> "dict[str, bytes]":
    """``{posix relpath: bytes}`` of what a library folder IS: everything
    under it except build/editor leftovers and the origin file. THE file set
    both packing and "changed since import" read, so they cannot disagree."""
    folder = Path(folder)
    out: dict[str, bytes] = {}
    for path in sorted(folder.rglob("*")):
        rel = path.relative_to(folder)
        if any(part in _PACK_SKIP_DIRS or part.endswith(".egg-info") for part in rel.parts[:-1]):
            continue
        if not path.is_file() or path.name in _PACK_SKIP_FILES or path.suffix in (".pyc", ".pyo"):
            continue
        out[rel.as_posix()] = path.read_bytes()
    return out


def _check_library_files(files: "dict[str, bytes]", name: str, where: str) -> None:
    from scifor.project.entities_file import DEFAULT_ENTITIES_FILENAME

    missing = [rel for rel in ("pyproject.toml", f"src/{name}/{DEFAULT_ENTITIES_FILENAME}") if rel not in files]
    if missing:
        raise LibraryError(f"{where} is not a SciStack library folder: no {', '.join(missing)}")


def pack(folder: "Path | str", out_path: "Path | str") -> PackReport:
    """Zip library *folder* (``pyproject.toml`` + ``src/<name>/``) to
    *out_path* as a ``.scimodule`` (the extension is appended when missing).
    The folder is read as it is on disk: the caller writes the canvas into it
    first (``library_authoring.export_library``)."""
    import datetime

    from scidb.project import archive

    started = time.monotonic()
    folder = Path(folder).resolve()
    name = folder.name
    out_path = Path(out_path)
    if out_path.suffix != SCIMODULE_EXTENSION:
        out_path = out_path.with_name(out_path.name + SCIMODULE_EXTENSION)
    files = library_folder_files(folder)
    _check_library_files(files, name, str(folder))
    project = _read_pyproject(folder)
    declarations = _read_folder_declarations(folder / "src" / name)
    sections = {_SCIMODULE_SECTION: files}
    manifest = {
        "format": SCIMODULE_FORMAT,
        "format_version": SCIMODULE_FORMAT_VERSION,
        "library": name,
        "version": str(project.get("version") or ""),
        "derived_from": declarations["derived_from"],
        "exported_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "scistack_version": _scistack_version(),
        "sections": archive.section_hashes(sections),
    }
    archive.write_archive(out_path, manifest, sections)
    data = out_path.read_bytes()
    report = PackReport(
        path=out_path, library=name, version=manifest["version"], files=sorted(files),
        bytes=len(data), sha256=archive.sha256(data),
    )
    Log.info(
        f"[library-export] packed {folder} -> {out_path}: {len(files)} file(s), "
        f"{report.bytes} bytes, sha256 {report.sha256[:12]}, version {report.version or '-'}, "
        f"in {time.monotonic() - started:.2f}s"
    )
    return report


def _scistack_version() -> str:
    try:
        from scidb import __version__

        return str(__version__)
    except Exception:  # pragma: no cover
        return ""


def read_scimodule(path: "Path | str") -> "tuple[dict, dict[str, bytes]]":
    """Open and check a ``.scimodule``: the archive checks
    (``scidb.project.archive``), then that it holds one library folder.
    Returns ``(manifest, {relpath: bytes})``."""
    from scidb.project import archive
    from scidb.project.init import validate_project_name

    path = Path(path)
    manifest, sections = archive.read_archive(
        path, format_version=SCIMODULE_FORMAT_VERSION, what="SciStack library file",
        error=LibraryError,
    )
    if manifest.get("format") != SCIMODULE_FORMAT or set(sections) != {_SCIMODULE_SECTION}:
        raise LibraryError(f"{path} is not a SciStack library file (format {manifest.get('format')!r})")
    name = str(manifest.get("library") or "")
    try:
        validate_project_name(name)
    except ValueError as e:
        raise LibraryError(f"{path}: library name {name!r} is not valid: {e}") from e
    files = sections[_SCIMODULE_SECTION]
    _check_library_files(files, name, str(path))
    return manifest, files


def describe_scimodule(path: "Path | str", into_dir: "Path | str") -> dict:
    """What importing *path* into *into_dir* would do, without writing:
    ``{"library", "version", "derived_from", "files", "target", "exists",
    "problem"}``. ``problem`` is the refusal :func:`unpack` would raise."""
    manifest, files = read_scimodule(path)
    target = Path(into_dir).resolve() / manifest["library"]
    problem = _target_problem(target) if target.exists() else None
    return {
        "library": manifest["library"],
        "version": manifest.get("version") or "",
        "derived_from": list(manifest.get("derived_from") or []),
        "exported_at": manifest.get("exported_at") or "",
        "files": len(files),
        "target": str(target),
        "exists": target.exists(),
        "problem": problem,
    }


def _target_problem(target: Path) -> str:
    changes = changed_since_import(target)
    if changes is None:
        state = "it was not imported from a library file"
    elif changes:
        state = f"it was changed since it was imported ({len(changes)} file(s): {', '.join(changes[:3])})"
    else:
        state = "unchanged since it was imported"
    return (
        f"{target} already exists ({state}). Nothing was written. Move or rename that "
        "folder first, or import into another folder that no project you use can also see."
    )


def unpack(path: "Path | str", into_dir: "Path | str") -> UnpackReport:
    """Write the library in ``.scimodule`` *path* to ``<into_dir>/<name>/``,
    byte for byte, plus :data:`ORIGIN_FILE`. Refuses (nothing written) when
    that folder already exists: an import never replaces a library. Runs
    none of the library's code."""
    import datetime

    from scidb.project import archive

    started = time.monotonic()
    path = Path(path)
    manifest, files = read_scimodule(path)
    name = manifest["library"]
    target = Path(into_dir).resolve() / name
    if target.exists():
        raise LibraryError(_target_problem(target))
    tmp = target.with_name(f".{name}.importing")
    if tmp.exists():
        import shutil

        shutil.rmtree(tmp)
    for rel, data in files.items():
        out = tmp / rel
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(data)
    origin = {
        "library": name,
        "version": manifest.get("version") or "",
        "derived_from": list(manifest.get("derived_from") or []),
        "file": path.name,
        "archive_sha256": archive.sha256(path.read_bytes()),
        "exported_at": manifest.get("exported_at") or "",
        "imported_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "files": {rel: archive.sha256(data) for rel, data in sorted(files.items())},
    }
    (tmp / ORIGIN_FILE).write_text(json.dumps(origin, indent=2, sort_keys=True), "utf-8")
    tmp.replace(target)
    Log.info(
        f"[library-import] unpacked {path} -> {target}: {len(files)} file(s), version "
        f"{origin['version'] or '-'}, archive sha256 {origin['archive_sha256'][:12]}, "
        f"in {time.monotonic() - started:.2f}s"
    )
    return UnpackReport(
        folder=target, library=name, version=origin["version"], files=sorted(files),
        source=str(path), derived_from=origin["derived_from"],
    )


def read_origin(folder: "Path | str") -> "dict | None":
    """The :data:`ORIGIN_FILE` of an imported library folder, or ``None``."""
    path = Path(folder) / ORIGIN_FILE
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text("utf-8"))
    except (OSError, ValueError) as e:
        Log.warn(f"[library-import] unreadable {path}: {e}")
        return None


def changed_since_import(folder: "Path | str") -> "list[str] | None":
    """The files of imported library *folder* that differ from what was
    imported (changed, added or removed), sorted; ``[]`` when none; ``None``
    when the folder was not imported from a ``.scimodule``."""
    from scidb.project import archive

    origin = read_origin(folder)
    if origin is None:
        return None
    imported = origin.get("files") or {}
    now = {rel: archive.sha256(data) for rel, data in library_folder_files(folder).items()}
    return sorted(rel for rel in set(imported) | set(now) if imported.get(rel) != now.get(rel))
