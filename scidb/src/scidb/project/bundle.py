"""
The ``.sciproject`` bundle: exporting and importing a whole project.

Plan ``.claude/plan-portability.md`` Stage 4; design
``docs/claude/portability.md``. A bundle is an ordinary zip with a different
extension::

    manifest.json        format, versions, project, options, sections + hashes
    config/scistack.toml the project config (this module's own section)
    <section>/...        one folder per section a provider wrote

**One owner for the format and the defaults.** :class:`ExportOptions` holds
the defaults (history on, derived data off, dependency wheels off); a CLI flag
or a GUI checkbox reads its default from here, never restates it. The
manifest, the zip layout and the hash check live only here.

**Sections are providers, passed in explicitly.** scidb never imports the GUI
or the plotting packages: the front end (CLI, GUI) passes the providers it
has -- the GUI's canvas section, the saved-plots section -- to
:func:`export_project` / :func:`import_project`. A provider is any object with
``name``, ``export(ctx) -> {relpath: bytes}`` and ``import_(ctx, files) ->
report``. The manifest lists only the sections actually written, so a bundle
never claims history or data it does not carry.

**Import makes a NEW project.** Into an existing project would be merging
(live collaboration, out of scope). The target folder may exist but must hold
no config and no database. Order: config section written, then
``scidb.project.init.init_project`` (fills in whatever the bundle did not carry),
then the database is created through the front end's opener (the GUI's
``headless.open_for_import``, which never runs the bundle's code), then each
provider imports.
"""

from __future__ import annotations

import io
import json
import re
import zipfile
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Protocol

from scistacklog import Log

from scidb.project import archive
from scidb.store import tables as table_registry

#: Bumped on any incompatible change; a mismatch is refused (beta: no migration).
FORMAT_VERSION = 1

EXTENSION = ".sciproject"
MANIFEST = archive.MANIFEST
CONFIG_SECTION = "config"
ENV_SECTION = "env"
ENV_FILE = "environment.json"

#: A provider's ``phase``: "files" sections are written before the project is
#: initialised and its database opened (the code: the new project's
#: ``src/<pkg>/`` must BE the exporter's); "database" sections (the default)
#: after, with ``ctx.db`` open.
PHASE_FILES = "files"
PHASE_DATABASE = "database"

HISTORY_SECTION = "history"
DATA_SECTION = "data"
#: Opt-in (``ExportOptions.include_wheelhouse``): a wheel of each library the
#: project lists, so an import can install them offline (scidb.project.environment).
WHEELHOUSE_SECTION = "wheelhouse"
WHEELHOUSE_INDEX = "wheelhouse.json"

#: ``ExportOptions.include_logs``: the end of ``scistack.log`` (the run
#: journal) and ``scistack-debug.log``, each under its own file name. Never
#: imported into the recipient's logs; kept in ``.scistack/imported/logs/``
#: (``scidb.project.imported``).
LOGS_SECTION = "logs"
#: How much of each log travels. 5,000 lines is the last several runs of the
#: debug file at DEBUG (~750 KB raw, ~100 KB in the zip) and months of the
#: journal -- enough to see what led up to a bug, far under GitHub's 25 MB
#: attachment limit.
LOG_TAIL_LINES = 5000

#: What ran, when, with what: the provenance graph and its schema rows, plus
#: the dataset intent that refers to them (exclusions, variant pins,
#: deletion tombstones). Never who (D-2026-10-08-1). Read from the table
#: registry (``TableDecl.bundle``), which owns the classification.
HISTORY_TABLES: tuple[str, ...] = table_registry.history_tables()

#: Rows that are dataset INTENT rather than facts: they govern a re-run, so
#: they go live even when the rest of the history is only kept as files.
INTENT_TABLES: tuple[str, ...] = table_registry.intent_tables()

#: What a warning calls each dataset-intent table (a user reads it), and how
#: to put it back by hand. A table missing here falls back to its name.
_INTENT_LABELS: dict[str, tuple[str, str]] = {
    "__scidb_schema_overrides": ("schema exclusion(s)", "re-exclude them (scidb.store.exclusions.exclude_schema)"),
    "_schema_key_type": (
        "schema key type declaration(s)",
        "re-declare them (db.set_schema_key_type, or the Numeric box on the PathInput)",
    ),
    "_schema_key_role": (
        "key role declaration(s) (planning / ragged keys)",
        "declare them again (scidb.store.key_roles.set_key_roles, or the Schema Keys dialog)",
    ),
    "_ragged_shared": (
        "ragged-value setting(s)",
        "set it again (scidb.store.key_roles.set_ragged_shared, or the Schema Keys dialog)",
    ),
    "_schema_key_expectation": (
        "schema key expectation setting(s)",
        "set them again (scidb set-key, or the Expected locations popup)",
    ),
    "_expectation_mark": (
        "Expected / Not expected mark(s)",
        "mark them again (scidb mark, or the Expected locations popup)",
    ),
}


def _value_free(schema_keys: list[str]) -> "dict[str, tuple[str | None, list[str]]]":
    """THE classification of every dataset-intent table by what names the
    exporter's VALUES (subject "S03", session "2") rather than its keys:
    ``{table: (keep condition, columns to clear)}``.

    Importing with ``value_rules=False`` ("this project runs on other data")
    keeps only the rows meeting the condition and loads the columns as NULL;
    the rest still governs a re-run because it names keys only. A rule that
    names no value (every key column NULL) would be about the whole variable
    or dataset and is kept; today every mark and exclusion names at least one
    key, so all of them are left out. ``test_every_intent_table_is_classified`` fails when
    a new intent table is missing here.
    """
    names_no_value = " AND ".join(f'"{k}" IS NULL' for k in schema_keys) or "TRUE"
    return {
        "_schema_key_type": (None, []),
        "_schema_key_role": (None, []),
        "_ragged_shared": (None, []),
        # Shared / per parent is about the key; the declared values are the data's.
        "_schema_key_expectation": (None, ["declared_values"]),
        "_expectation_mark": (names_no_value, []),
        "__scidb_schema_overrides": (names_no_value, []),
    }


def _value_rule_rows(duck, schema_keys: list[str]) -> dict[str, int]:
    """``{table: rows}`` of dataset-intent rows that name a value
    (:func:`_value_free`), for the manifest: the import dialog asks "same
    data or other data?" only when there is something to leave out."""
    out: dict[str, int] = {}
    for table, (condition, cleared) in _value_free(schema_keys).items():
        if not duck.table_exists(table):
            continue
        tests = []
        if condition:
            tests.append(f"NOT coalesce(({condition}), FALSE)")
        tests += [f'"{c}" IS NOT NULL' for c in cleared]
        if not tests:
            continue
        n = int(duck.fetchone(f'SELECT count(*) FROM "{table}" WHERE {" OR ".join(tests)}')[0])
        if n:
            out[table] = n
    return out


def _value_rules_left_out(loaded: dict) -> dict[str, int]:
    """``{table: rows}`` a ``value_rules=False`` load left out or cleared."""
    out = dict(loaded.get("left_out") or {})
    for table, n in (loaded.get("cleared") or {}).items():
        out[table] = out.get(table, 0) + n
    return out


def _value_rules_warning(left_out: dict[str, int], kept_at: "Path | None") -> "str | None":
    """The import warning for rules naming the exporter's values that were
    left out on purpose (never silent: feedback, never drop data silently)."""
    if not left_out:
        return None
    what = ", ".join(
        f"{n} {_INTENT_LABELS.get(t, (t, ''))[0]}"
        + (" (their declared values; shared / per parent kept)" if t == "_schema_key_expectation" else "")
        for t, n in sorted(left_out.items())
    )
    where = f" They are kept, unapplied, in the imported run history at {kept_at}." if kept_at else ""
    return (
        f"rules naming the exporter's values NOT applied, because this project runs on "
        f"other data: {what}.{where} To apply one here, {'; '.join(_INTENT_LABELS.get(t, (t, f'restore {t} by hand'))[1] for t in sorted(left_out))}"
    )


def _intent_rows(duck) -> dict[str, int]:
    """``{table: rows}`` of the dataset-intent tables that hold any. The
    manifest records it, so an import that cannot apply them says exactly
    what was left behind."""
    out: dict[str, int] = {}
    for table in INTENT_TABLES:
        if duck.table_exists(table):
            n = int(duck.fetchone(f'SELECT count(*) FROM "{table}"')[0])
            if n:
                out[table] = n
    return out


def _intent_not_applied(manifest: dict, why: str) -> "str | None":
    """The import warning for dataset intent that did not go live, or None
    when the exporter had none. Never silent (feedback: never drop data
    silently); an older bundle without the count gets the general warning."""
    rows = manifest.get("intent_rows")
    if rows is not None and not rows:
        return None
    if rows is None:
        what = "its dataset rules (schema exclusions, schema key types), if it had any"
        fix = "re-declare them in this project"
    else:
        what = ", ".join(f"{n} {_INTENT_LABELS.get(t, (t, ''))[0]}" for t, n in sorted(rows.items()))
        fix = "; ".join(_INTENT_LABELS.get(t, (t, f"restore {t} by hand"))[1] for t in sorted(rows))
    return f"dataset rules NOT applied: {what}, because {why}. To keep them, {fix}"


def _warn_intent(report, manifest: dict, why: str) -> None:
    warning = _intent_not_applied(manifest, why)
    if warning is not None:
        report.warnings.append(warning)
        Log.warn(f"[bundle] {warning}")


def _refresh_intent(db) -> None:
    """Loaded key types must reach the open database's cache, or this process
    keeps saving with none until its next reopen."""
    refresh = getattr(db, "_refresh_schema_key_types", None)
    if refresh is not None:
        refresh()
        Log.info(f"[bundle] schema key types now {getattr(db, 'dataset_schema_key_types', {})}")

class BundleError(ValueError):
    """A bundle that cannot be written or read, with the reason."""


@dataclass(frozen=True)
class ExportOptions:
    """What an export includes. THE defaults (decided 2026-10-08): history
    is small and is what a reproduction check compares against; derived data
    can be large, so the user opts in; dependency wheels are for long-term
    copies (a library that may not be installable later)."""

    include_history: bool = True
    include_data: bool = False
    include_wheelhouse: bool = False
    #: The last ``LOG_TAIL_LINES`` lines of the journal and the debug file
    #: (issue #20): what whoever receives the bundle needs to debug it. On by
    #: default: small, and the bug reporter's export is the default export.
    include_logs: bool = True
    #: WHERE each PathInput's files are on the exporter's computer. Off, a
    #: bundle names a data folder (``{gait_data}``) without saying where it is
    #: (``scidb.project.path_redaction``). On, the folders travel for
    #: reference; an import never uses them as they are.
    include_path_locations: bool = False

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: "dict | None") -> "ExportOptions":
        known = {f: (data or {})[f] for f in cls.__dataclass_fields__ if f in (data or {})}
        return cls(**known)


@dataclass
class ExportContext:
    root: Path
    db: Any
    options: ExportOptions
    package: "str | None"
    #: ``scidb.project.path_redaction.PathRedaction`` when the export hides
    #: PathInput locations, else ``None``. A section that writes a location
    #: passes it through this when it is not ``None``.
    redaction: Any = None


@dataclass
class ExportReport:
    """What an export did beyond writing the file, filled in by
    :func:`export_project` when the caller passes one."""

    path: "Path | None" = None
    #: Present only when locations were hidden (``RedactionReport.to_dict``).
    redaction: "dict | None" = None
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {"path": str(self.path) if self.path else None,
                "redaction": self.redaction, "warnings": list(self.warnings)}


@dataclass
class ImportContext:
    root: Path
    #: ``None`` in the "files" phase (the database is not open yet).
    db: Any
    db_path: Path
    schema_keys: list[str]
    manifest: dict
    #: Exporter schema key -> recipient key (``scidb.project.schema_map.KeyMap``);
    #: identity when the schema was kept. Each section remaps its own data.
    key_map: Any = None
    #: Collects what each remap dropped or flagged (``schema_map.MapReport``).
    map_report: Any = None
    #: Whether the bundle's history AND data went into the live database
    #: (verbatim). The GUI section then copies its tables verbatim too.
    history_live: bool = False


class SectionProvider(Protocol):
    name: str
    #: Optional; ``PHASE_DATABASE`` when absent.
    phase: str

    def export(self, ctx: ExportContext) -> "dict[str, bytes]": ...

    def import_(self, ctx: ImportContext, files: "dict[str, bytes]") -> dict: ...


@dataclass
class Bundle:
    """A read, hash-checked bundle."""

    manifest: dict
    #: ``{section: {relpath: bytes}}``
    sections: dict[str, dict[str, bytes]] = field(default_factory=dict)


@dataclass
class ImportReport:
    root: Path
    db_path: Path
    package: str
    schema_keys: list[str]
    created: list[Path] = field(default_factory=list)
    sections: dict[str, dict] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        """JSON-serialisable: what the CLI's ``--json`` prints and the GUI's
        import command reads back."""
        return json.loads(json.dumps({
            "root": str(self.root),
            "db_path": str(self.db_path),
            "package": self.package,
            "schema_keys": list(self.schema_keys),
            "created": [str(p) for p in self.created],
            "sections": self.sections,
            "warnings": list(self.warnings),
        }, default=str))


def _scistack_version() -> str:
    from scidb import __version__

    return __version__


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def _config_section(root: Path, relative_paths: bool = False) -> "dict[str, bytes]":
    """The project config. *relative_paths* (a location-hiding export, which
    leaves the exporter's root out of the manifest) makes its absolute
    in-project paths relative here, the same transform import applies with the
    manifest's root."""
    from scifor.project import config_file
    from scifor.project.config import project_config_at

    config = project_config_at(root)
    if config is None:
        return {}
    data = config.read_bytes()
    if relative_paths:
        section = _toml_loads(data.decode("utf-8"))
        new = _config_paths_relative(section, root.as_posix())
        if new != json.loads(json.dumps(section, default=str)):
            data = config_file.render(new).encode("utf-8")
            Log.info("[redaction] config: in-project paths made relative")
    return {"scistack.toml": data}


def _hide_locations(sections: "dict[str, dict[str, bytes]]", redaction) -> list:
    """Hide PathInput locations in every section already built, in place:
    entities files of the code section, then every table dump. Returns the
    ``[(where, label, count)]`` still found in a table cell.

    Runs AFTER all providers, so every folder a declaration revealed is a
    needle by the time the history text is searched. Saved data
    (``DATA_SECTION``) is exported as it is."""
    from scidb.project import path_redaction, table_copy
    from scifor.project.entities_file import PATH_INPUTS

    for rel, data in list(sections.get("code", {}).items()):
        if not rel.endswith(".toml"):
            continue
        try:
            text = data.decode("utf-8")
            if PATH_INPUTS not in _toml_loads(text):
                continue
        except Exception:
            continue
        text, changed = _map_path_inputs(
            text,
            lambda name, arms: [redaction.arm(name, a, f"code/{rel}") for a in arms],
        )
        if changed:
            sections["code"][rel] = text.encode("utf-8")
            Log.info(f"[redaction] code/{rel}: location removed from {changed}")

    left: list = []
    for name, files in sections.items():
        if name == DATA_SECTION:
            continue
        for rel in [r for r in files if r == table_copy.TABLES_FILE or r.endswith("/" + table_copy.TABLES_FILE)]:
            prefix = rel[: -len(table_copy.TABLES_FILE)]
            dump = {r[len(prefix):]: d for r, d in files.items() if r.startswith(prefix) and "/" not in r[len(prefix):]}
            new, found = path_redaction.redact_tables(dump, redaction, f"{name}/{prefix}".rstrip("/"))
            for r in dump:
                del files[prefix + r]
            files.update({prefix + r: d for r, d in new.items()})
            left += found

    # Logs quote folders freely (every file a run read); they are text WE
    # wrote, so unlike code they are rewritten rather than refused. Last, so
    # every needle the tables added is known.
    for rel, data in list(sections.get(LOGS_SECTION, {}).items()):
        where = f"{LOGS_SECTION}/{rel}"
        sections[LOGS_SECTION][rel] = redaction.log_text(data.decode("utf-8", errors="replace"), where).encode("utf-8")
    return left


def _logs_section() -> "dict[str, bytes]":
    """The last ``LOG_TAIL_LINES`` of each log this process writes (the files
    ``configure_database`` put beside the project's database), keyed by file
    name. A log that is not attached or is empty is left out. Which files
    those are is scistacklog's to know (``Log.tails``)."""
    files = {name: text.encode("utf-8") for name, text in Log.tails(LOG_TAIL_LINES).items()}
    Log.info(
        f"[bundle] logs section: {', '.join(f'{k} ({len(v)} bytes)' for k, v in files.items()) or 'no log attached'}"
    )
    return files


def _env_section() -> "dict[str, bytes]":
    """What the project ran under: Python, platform, every installed
    distribution with its version. MATLAB is recorded only when a MATLAB
    engine is ALREADY loaded in this process -- an export never starts one."""
    import importlib.metadata
    import platform
    import sys

    dists = {}
    for dist in importlib.metadata.distributions():
        name = dist.metadata.get("Name")
        if name:
            dists[_canonical_dist(name)] = dist.version
    matlab = None
    if "matlab.engine" in sys.modules:
        try:
            matlab = getattr(sys.modules["matlab.engine"], "__version__", "loaded")
        except Exception:  # pragma: no cover - defensive
            matlab = "loaded"
    env = {
        "libraries": _library_distributions(),
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "matlab": matlab,
        "distributions": dict(sorted(dists.items())),
    }
    return {ENV_FILE: json.dumps(env, indent=2).encode("utf-8")}


def _library_distributions() -> dict:
    """``{import name: {"distribution", "version"}}`` for every library the
    project lists, so a recipient can install a missing one by its
    DISTRIBUTION name (a library's import name need not match it).
    ``distribution`` is None for a library no installed distribution
    provides (it is on sys.path by other means)."""
    import importlib.metadata

    from scifor.project.names import library_packages

    try:
        mapping = importlib.metadata.packages_distributions()
    except Exception:  # pragma: no cover - very old importlib.metadata
        mapping = {}
    out = {}
    for lib in sorted(library_packages()):
        dists = mapping.get(lib) or []
        dist = dists[0] if dists else None
        version = None
        if dist:
            try:
                version = importlib.metadata.version(dist)
            except importlib.metadata.PackageNotFoundError:
                version = None
        out[lib] = {"distribution": dist, "version": version}
    return out


def _wheelhouse_section() -> "dict[str, bytes]":
    """A wheel of every listed library (``scidb.project.environment.library_wheel``),
    plus an index naming the ones that could not be built and why -- a
    missing wheel never fails the export."""
    import tempfile

    from scidb.project.environment import library_wheel
    from scifor.project.names import library_packages

    files: dict[str, bytes] = {}
    built, missing = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for lib in sorted(library_packages()):
            try:
                wheel = library_wheel(lib, Path(tmp))
            except Exception as e:  # reported, never fatal
                missing.append({"library": lib, "reason": str(e)})
                Log.warn(f"[bundle] wheelhouse: no wheel for {lib}: {e}")
                continue
            files[wheel.name] = wheel.read_bytes()
            built.append({"library": lib, "wheel": wheel.name})
    files[WHEELHOUSE_INDEX] = json.dumps({"built": built, "missing": missing}, indent=2).encode()
    Log.info(f"[bundle] wheelhouse: {len(built)} wheel(s), {len(missing)} missing")
    return files


def _canonical_dist(name: str) -> str:
    """A distribution name as PEP 503 compares it (``Foo_Bar`` -> ``foo-bar``)."""
    import re

    return re.sub(r"[-_.]+", "-", name).lower()


def check_environment(root: Path, env: dict) -> dict:
    """Compare the project's DECLARED dependencies (its ``pyproject.toml``)
    with what is installed here, using the versions the exporter ran.

    Returns ``{"python": {"exported", "here"}, "missing": [...],
    "different": [{"name", "exported", "here"}], "install": "pip ..." | None,
    "missing_libraries": [...], "missing_requirements": [...]}``. The last is what
    an install would add (``scidb.project.environment``): MISSING packages only, at the
    exporter's version, libraries by their distribution name.
    Nothing is installed: SciStack does not manage environments.
    """
    import importlib.metadata
    import platform
    import re

    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python 3.10
        import tomli as tomllib

    exported = env.get("distributions") or {}
    pyproject = root / "pyproject.toml"
    declared: list[str] = []
    if pyproject.is_file():
        try:
            deps = tomllib.loads(pyproject.read_text()).get("project", {}).get("dependencies", [])
        except Exception as e:
            Log.warn(f"[bundle] could not read {pyproject}: {e}")
            deps = []
        for req in deps:
            m = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)", str(req))
            if m:
                declared.append(_canonical_dist(m.group(1)))

    missing, different, pins = [], [], []
    for name in declared:
        try:
            here = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            here = None
        then = exported.get(name)
        if here is None:
            missing.append(name)
        elif then and here != then:
            different.append({"name": name, "exported": then, "here": here})
        else:
            continue
        pins.append(f"{name}=={then}" if then else name)
    # What an install would add: the MISSING ones only, at the exporter's
    # version when known (a version that differs is reported, never changed:
    # scidb.project.environment). Libraries by their distribution name.
    missing_requirements = [
        f"{name}=={exported[name]}" if exported.get(name) else name for name in missing
    ]
    import importlib.util

    missing_libraries = []
    for lib, info in sorted((env.get("libraries") or {}).items()):
        if importlib.util.find_spec(lib) is not None:
            continue
        dist, ver = (info or {}).get("distribution"), (info or {}).get("version")
        missing_libraries.append(lib)
        if dist:
            req = f"{dist}=={ver}" if ver else dist
            if _canonical_dist(dist) not in {_canonical_dist(m.split("==")[0]) for m in missing_requirements}:
                missing_requirements.append(req)
    report = {
        "python": {"exported": env.get("python"), "here": platform.python_version()},
        "missing": missing,
        "different": different,
        "missing_libraries": missing_libraries,
        "missing_requirements": missing_requirements,
        "install": ("pip install " + " ".join(f'"{p}"' for p in pins)) if pins else None,
    }
    Log.info(
        f"[bundle] environment: {len(declared)} declared dependenc(ies), "
        f"{len(missing)} missing, {len(different)} at another version"
    )
    return report


def _data_tables(duck) -> list[str]:
    """The derived data: every variable's table (``_registered_types``), the
    save events, and the variable metadata tables (``TableDecl.bundle ==
    BUNDLE_DATA`` in the table registry)."""
    tables = list(table_registry.data_tables())
    try:
        tables += [r[0] for r in duck.fetchall("SELECT table_name FROM _registered_types")]
    except Exception as e:  # no variable was ever saved
        Log.info(f"[bundle] no _registered_types ({e}); no variable tables")
    return tables


def _views(duck) -> list[str]:
    """Every user view (scidb's per-variable views over the data)."""
    return [
        r[0]
        for r in duck.fetchall(
            "SELECT view_name FROM duckdb_views() WHERE schema_name = 'main' AND NOT internal"
        )
    ]


def export_project(
    root: "Path | str",
    db,
    out_path: "Path | str",
    *,
    options: "ExportOptions | None" = None,
    providers: "list[SectionProvider] | None" = None,
    report: "ExportReport | None" = None,
) -> Path:
    """Write the project at *root* (whose database *db* the caller opened) to
    *out_path* (``.sciproject`` appended when missing). Returns the path; *report*,
    when given, is filled with what else the export did.

    Without ``options.include_path_locations`` the PathInput folders are removed
    from every section (``scidb.project.path_redaction``); a folder that is
    still in a file afterwards -- code is never rewritten -- raises
    ``BundleError`` and writes nothing."""
    from scifor.project.discovery import own_package_dir, read_project_name

    root = Path(root).resolve()
    options = options or ExportOptions()
    out_path = Path(out_path)
    if out_path.suffix != EXTENSION:
        out_path = out_path.with_name(out_path.name + EXTENSION)
    own = own_package_dir(root)
    package = own[0] if own else read_project_name(root)
    Log.info(f"[bundle] export_project: root={root} -> {out_path} options={options.to_dict()}")

    if options.include_data and not options.include_history:
        raise BundleError(
            "derived data needs its history: data without the record of what "
            "produced it cannot be loaded consistently (include_history=True)"
        )
    from scidb.project.path_redaction import PathRedaction

    redaction = None if options.include_path_locations else PathRedaction(root, package)
    ctx = ExportContext(root=root, db=db, options=options, package=package, redaction=redaction)
    sections: dict[str, dict[str, bytes]] = {
        CONFIG_SECTION: _config_section(root, relative_paths=redaction is not None),
        ENV_SECTION: _env_section(),
    }
    from scidb.project import table_copy

    intent_rows = _intent_rows(db._duck)
    if options.include_history:
        sections[HISTORY_SECTION] = table_copy.dump(db._duck, list(HISTORY_TABLES))
    elif intent_rows:
        Log.warn(
            f"[bundle] export without history: dataset rules {intent_rows} do not "
            f"travel (they ride in the history section); the import will warn"
        )
    if options.include_data:
        sections[DATA_SECTION] = table_copy.dump(
            db._duck, _data_tables(db._duck), _views(db._duck)
        )
    if options.include_wheelhouse:
        sections[WHEELHOUSE_SECTION] = _wheelhouse_section()
    if options.include_logs:
        logs = _logs_section()
        if logs:
            sections[LOGS_SECTION] = logs
    for provider in providers or []:
        if provider.name in sections:
            raise BundleError(f"two sections named {provider.name!r}")
        files = provider.export(ctx) or {}
        sections[provider.name] = files
        Log.info(f"[bundle] section {provider.name}: {len(files)} file(s)")

    table_leftovers = _hide_locations(sections, redaction) if redaction is not None else []

    manifest = {
        "format_version": FORMAT_VERSION,
        "scistack_version": _scistack_version(),
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "project": {
            "package": package,
            "database": Path(str(db.dataset_db_path)).name,
            "schema_keys": list(db.dataset_schema_keys),
            # Each key's parent: the tree travels with the keys (the database
            # table is not bundled; see store.tables SCHEMA_KEY_PARENT).
            "schema_parents": dict(db.schema_tree.parent_of),
            # Lets import turn the exporter's absolute in-project config paths
            # back into relative ones (the GUI's first-write seeds).
            # Left out when locations are hidden: it names the exporter's folder
            # (the config's paths were made relative at export instead).
            **({} if redaction is not None else {"root": root.as_posix()}),
        },
        # {root name: the exporter's folder}, for the import to show.
        "data_folders": {} if redaction is not None else _named_folders(sections.get("code", {})),
        "options": options.to_dict(),
        #: Dataset-intent rows the exporter held, for the import's warnings.
        "intent_rows": intent_rows,
        #: Of those, the rows naming the exporter's values (_value_free): what
        #: an import onto other data (value_rules=False) leaves out.
        "value_rule_rows": _value_rule_rows(db._duck, list(db.dataset_schema_keys)),
        "sections": archive.section_hashes(sections),
    }

    if redaction is not None:
        from scidb.project import path_redaction

        found = table_leftovers + path_redaction.leftovers(
            {**sections, "": {MANIFEST: json.dumps(manifest).encode("utf-8")}},
            redaction,
            skip={DATA_SECTION},
        )
        redaction.report.remaining = found
        Log.info(
            f"[redaction] hidden {len(redaction.report.hidden)} location(s), replaced "
            f"{sum(redaction.report.replaced.values())} in text, {len(found)} place(s) remain"
        )
        if found:
            raise BundleError(path_redaction.refusal(found))
        if report is not None:
            report.redaction = redaction.report.to_dict()
            if options.include_data:
                report.warnings.append(
                    "saved data is exported as it is; SciStack does not look inside it "
                    "for folder names"
                )

    archive.write_archive(out_path, manifest, sections)
    Log.info(
        f"[bundle] wrote {out_path}: sections {sorted(sections)}, "
        f"{sum(len(f) for f in sections.values())} file(s)"
    )
    if report is not None:
        report.path = out_path
    return out_path


#: What :func:`zip_for_attachment` writes. GitHub (and most issue trackers and
#: mail filters) refuse an unknown extension such as ``.sciproject`` but take a
#: ``.zip``.
ATTACHMENT_EXTENSION = EXTENSION + ".zip"


def zip_for_attachment(bundle_path: "Path | str", out_path: "Path | str") -> Path:
    """Wrap the bundle at *bundle_path* in a plain ``.zip`` at *out_path*
    (``.zip`` appended when missing), holding the bundle as its one member.
    Unzipping it gives back the ``.sciproject`` byte for byte, so the receiver
    imports it as usual -- nothing on the import side knows about this.

    The member is STORED: a bundle is already deflated."""
    bundle_path = Path(bundle_path)
    out_path = Path(out_path)
    if out_path.suffix != ".zip":
        out_path = out_path.with_name(out_path.name + ".zip")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".tmp")
    with zipfile.ZipFile(tmp, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.write(bundle_path, arcname=bundle_path.name)
    tmp.replace(out_path)
    Log.info(
        f"[bundle] zip_for_attachment: {bundle_path.name} "
        f"({bundle_path.stat().st_size} bytes) -> {out_path} ({out_path.stat().st_size} bytes)"
    )
    return out_path


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def read_bundle(path: "Path | str") -> Bundle:
    """Open and check a bundle: format version, every listed file present
    with the hash the manifest recorded, nothing unlisted
    (``scidb.project.archive``, the one owner of those checks)."""
    path = Path(path)
    manifest, sections = archive.read_archive(
        path, format_version=FORMAT_VERSION, what="SciStack bundle", error=BundleError
    )
    Log.info(f"[bundle] read {path}: sections {sorted(sections)}")
    return Bundle(manifest=manifest, sections=sections)


# ---------------------------------------------------------------------------
# Importing
# ---------------------------------------------------------------------------


def _toml_loads(text: str) -> dict:
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python 3.10
        import tomli as tomllib
    return tomllib.loads(text)


def _relative_to_exporter(value: Any, exporter_root: "str | None") -> Any:
    """An absolute path inside the exporter's project, made relative (``.``
    for the root itself); anything else unchanged. The GUI's first-write
    seeds were absolute, which named the exporter's folders on every other
    machine (Stage 1 notes)."""
    if not exporter_root or not isinstance(value, str):
        return value
    norm = value.replace("\\", "/").rstrip("/")
    er = exporter_root.replace("\\", "/").rstrip("/")
    if norm == er:
        return "."
    if norm.startswith(er + "/"):
        return norm[len(er) + 1:]
    return value


def _config_paths_relative(section: dict, exporter_root: "str | None") -> dict:
    """A copy of the parsed ``scistack.toml`` with its absolute in-project
    paths made relative to *exporter_root*. The one place that knows which
    config keys hold paths: import uses it with the manifest's root, a
    location-hiding export with the real one."""
    new = json.loads(json.dumps(section, default=str))

    def rel(v):
        return _relative_to_exporter(v, exporter_root)

    if isinstance(new.get("modules"), list):
        new["modules"] = list(dict.fromkeys(rel(m) for m in new["modules"]))
    for key in ("entities_file", "glue_dir", "variable_file"):
        if key in new:
            new[key] = rel(new[key])
    matlab = new.get("matlab")
    if isinstance(matlab, dict):
        for key in ("functions", "variables", "sources"):
            if isinstance(matlab.get(key), list):
                matlab[key] = list(dict.fromkeys(rel(m) for m in matlab[key]))
        for key in ("variable_dir", "entities_file"):
            if key in matlab:
                matlab[key] = rel(matlab[key])
    return new


def _write_config(path: Path, data: bytes, kmap, exporter_root, report) -> None:
    """Write the bundle's ``scistack.toml`` into the new project: in-project
    absolute paths made relative, schema-keyed tables (``[schema_keys]``,
    ``[aliases]``, ``[colors]``) remapped. Unchanged -> the bytes verbatim
    (comments kept); changed -> through ``config_file`` (every key kept)."""
    from scifor.project import config_file

    section = _toml_loads(data.decode("utf-8"))
    new = kmap.config_tables(_config_paths_relative(section, exporter_root), report)

    if new == json.loads(json.dumps(section, default=str)):
        path.write_bytes(data)
        Log.info(f"[bundle] config written verbatim: {path}")
    else:
        config_file.write(path, new)
        Log.info(f"[bundle] config written with paths made relative / keys remapped: {path}")


def _declared_path_inputs(root: Path) -> "tuple[Path, str, dict[str, list[dict]]] | None":
    """The PathInputs the project at *root*'s entities TOML declares, as
    ``(file, text, {name: [{"template", "root_folder", "aliases"}, ...]})``
    (one dict per arm; ``aliases`` is ``{}`` when the arm has none), or
    ``None`` when the project has no entities file. The one
    reader both the import rewrite and :func:`preview` use."""
    from scifor.project.config import project_config_at, read_scistack_section

    from scifor.project.entities_file import PATH_INPUTS, resolve_entities_path

    config = project_config_at(root)
    path = resolve_entities_path(root, read_scistack_section(config)) if config else None
    if path is None or not Path(path).is_file():
        return None
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    return path, text, _arms_in(text)


def _arms_in(text: str) -> "dict[str, list[dict]]":
    """The ``[path_inputs]`` of an entities file's *text*: ``{name: [{"template",
    "root_folder", "aliases", "key_regex"}, ...]}``, one dict per arm. THE
    reader of the section: import, preview and a location-hiding export."""
    from scifor.project.entities_file import PATH_INPUTS

    declared = {}
    for name, raw in (_toml_loads(text).get(PATH_INPUTS) or {}).items():
        raw_arms = raw if isinstance(raw, list) else [raw]
        declared[name] = [
            {"template": a, "root_folder": None, "aliases": {}, "key_regex": {}}
            if isinstance(a, str) else
            {
                "template": a.get("template", ""),
                "root_folder": a.get("root_folder"),
                "aliases": a.get("aliases") or {},
                "key_regex": a.get("key_regex") or {},
            }
            for a in raw_arms
        ]
    return declared


def _map_path_inputs(text: str, per_name: "Callable[[str, list[dict]], list[dict]]") -> "tuple[str, list[str]]":
    """*text* with every ``[path_inputs]`` entry whose arms *per_name* changes
    re-rendered (the rest of the file, comments included, is untouched), and
    the names changed. THE writer: import's roots and key remap and an
    export's hidden locations both go through it."""
    from scifor.project.entities_file import PATH_INPUTS, render_path_input_value, upsert_entry

    changed = []
    for name, arms in _arms_in(text).items():
        new_arms = per_name(name, arms)
        if new_arms == arms:
            continue
        first, rest = new_arms[0], new_arms[1:]
        text = upsert_entry(
            text, PATH_INPUTS, name,
            render_path_input_value(
                first["template"], first["root_folder"], rest, first["aliases"], first["key_regex"]
            ),
        )
        changed.append(name)
    return text, changed


def _named_folders(code: "dict[str, bytes]") -> "dict[str, str]":
    """``{root name: its folder on this machine}`` for every ``{name}`` the
    entities files among *code* use."""
    from scifor.project.machine import machine_config, root_name

    roots = machine_config().roots
    used = set()
    for rel, data in code.items():
        if rel.endswith(".toml"):
            try:
                arms = _arms_in(data.decode("utf-8"))
            except ValueError:
                continue
            used |= {root_name(a["root_folder"] or "") for each in arms.values() for a in each}
    return {name: roots[name] for name in sorted(used - {None}) if name in roots}


def _placed_arms(declared: "dict[str, list[dict]]", project: dict) -> "tuple[dict, dict[str, dict]]":
    """The declared arms with every location behind a root's name, and those
    roots: ``({name: arms}, {root: {"path_inputs", "was"}})``. A folder an
    exporter wrote out in full gets a name here, so an import never takes the
    exporter's folder for this machine's. THE rule import and preview share."""
    from scifor.pathinput import place_template
    from scifor.project.machine import (
        is_relative, machine_config, new_root_name, path_below, root_for, root_name,
    )

    placed: dict = {}
    roots: dict[str, dict] = {}
    named = {root_name(a["root_folder"] or "") for arms in declared.values() for a in arms} - {None}
    for name, arms in declared.items():
        placed[name] = []
        for arm in arms:
            template, folder = place_template(arm["template"], arm["root_folder"], project.get("root"))
            if folder is not None and is_relative(folder):  # in the project: travels with it
                placed[name].append({**arm, "template": template, "root_folder": folder})
                continue
            root = root_name(folder or "")
            was = None
            if folder is not None and root is None:
                was = folder
                root = next((n for n, r in roots.items() if r["was"] and path_below(was, r["was"]) == ""), None)
            if folder is not None and root is None:
                # root_for knows this machine's names; the project's own count too.
                root = root_for(folder, str(project.get("package") or "project"))
                if root in named or root in roots:
                    root = new_root_name(root, {*named, *roots, *machine_config().roots})
            if was is not None:
                folder = f"{{{root}}}"
            placed[name].append({**arm, "template": template, "root_folder": folder})
            if root is not None:
                entry = roots.setdefault(root, {"path_inputs": [], "was": was})
                if name not in entry["path_inputs"]:
                    entry["path_inputs"].append(name)
    return placed, roots


def _rewrite_path_inputs(
    root: Path, kmap, path_roots: "dict[str, str]", report, manifest: dict
) -> dict:
    """The PathInputs the new project's entities TOML declares: template
    placeholders renamed through *kmap*, and no location of the exporter's
    (:func:`_placed_arms`). *path_roots* (``{root name: folder}``, the
    recipient's copy of the raw data, which is never touched) goes to this
    machine's ``machine.toml``, not into the project; a folder inside the new
    project needs no root and is written from it (``data``). A root still without
    a folder is reported, as is a folder given for an unknown name. PathInputs
    declared in Python source cannot be rewritten here."""
    from scifor.pathinput import place_template
    from scifor.project import machine

    out = {"rewritten": [], "roots": [], "unknown_roots": []}
    found = _declared_path_inputs(root)
    if found is None:
        out["unknown_roots"] = sorted(path_roots)
        return out
    path, text, declared = found
    placed, roots = _placed_arms(declared, manifest.get("project") or {})
    out["unknown_roots"] = sorted(set(path_roots) - set(roots))

    folder_of: dict[str, str] = {}  # what "{name}" becomes in the entities file
    for name, entry in roots.items():
        given, here = path_roots.get(name), machine.machine_config().roots.get(name)
        now, folder = name, given or here
        if given is not None and machine.path_below(given, root) is not None:
            folder_of[name] = given
        elif given is not None:
            try:
                machine.set_root(now, given)
            except machine.RootTaken:
                # Another project here has the name for another folder.
                now = machine.new_root_name(name, machine.machine_config().roots)
                machine.set_root(now, given)
            except ValueError as e:
                raise BundleError(f"--path-root {name}: {e}") from e
        if name not in folder_of:
            folder_of[name] = f"{{{now}}}"
        out["roots"].append({
            "name": now, "folder": folder, "path_inputs": entry["path_inputs"],
            "status": "set" if given else "already set here" if here else "not set",
        })
        if folder is None:
            report.flagged.append(
                (f"PathInput {', '.join(entry['path_inputs'])}",
                 f"its data folder {{{now}}} is not set on this computer; choose it in the PathInput's settings")
            )

    def remap(name: str, _arms: "list[dict]") -> "list[dict]":
        arms = []
        for arm in placed[name]:
            arm = kmap.path_input_arm(arm, f"PathInput {name}", report)
            written = arm["root_folder"] or ""
            base = machine.root_name(written)
            if base is not None:
                written = folder_of[base] + written[len(base) + 2:]
            template, folder = place_template(arm["template"], written or None, root)
            arms.append({**arm, "template": template, "root_folder": folder})
        return arms

    new_text, out["rewritten"] = _map_path_inputs(text, remap)
    if out["rewritten"]:
        path.write_text(new_text, encoding="utf-8")
    Log.info(
        f"[bundle] PathInputs: {len(out['rewritten'])} rewritten; data folders "
        f"{[(r['name'], r['status'], r['folder']) for r in out['roots']]}; "
        f"{len(out['unknown_roots'])} given for unknown names"
    )
    return out


def _import_history_and_data(bundle, db, root: Path, kmap, import_history: bool,
                             manifest: dict, report, value_rules: bool = True) -> bool:
    """Put the bundle's history (and data) where it belongs; return whether
    they went LIVE.

    The live database only ever holds history TOGETHER with its data, both
    verbatim (decided 2026-10-08): history whose data is not here would say
    records exist that cannot be loaded. So:

    * data + history, schema kept, history wanted -> both loaded live;
    * history without data (the default bundle), or into another schema ->
      the history is KEPT AS FILES in ``.scistack/imported/run-history/``
      (``scidb.project.imported``), the bundle's own Parquet files, for audit
      and ``scistack verify``; its dataset intent (``INTENT_TABLES``:
      exclusions, schema key types) still goes live when the schema was kept,
      because it governs a re-run;
    * data into another schema -> not imported (it describes a dataset with
      a different shape), reported;
    * ``value_rules=False`` (this project runs on OTHER data) -> like the
      kept-as-files case: data not imported (it is the exporter's dataset), and
      of the dataset intent only what names keys goes live; the rules naming
      the exporter's values (:func:`_value_free`) stay in the run-history
      files, warned.

    Dataset intent that does not go live (no history in the bundle, history
    declined, another schema) is a WARNING naming what was left behind
    (:func:`_intent_not_applied`), never silent.
    """
    from scidb.project import table_copy

    history = bundle.sections.get(HISTORY_SECTION)
    data = bundle.sections.get(DATA_SECTION)
    #: kept_at: the run-history folder when the history was kept as files.
    out: dict = {"live": False, "kept_at": None, "intent_loaded": [], "data": None}
    if history is None and data is None:
        _warn_intent(report, manifest, "the project was exported without its run history")
        return False
    if not import_history:
        out["data"] = "not imported (history opted out)" if data else None
        report.sections[HISTORY_SECTION] = out
        report.warnings.append("the bundle's run history was not imported (opted out)")
        _warn_intent(report, manifest, "the run history was declined at import")
        return False

    if data is not None and history is not None and kmap.is_identity and value_rules:
        out["history"] = table_copy.load(db._duck, history)
        out["data"] = table_copy.load(db._duck, data)
        _refresh_intent(db)
        out["live"] = True
        report.sections[HISTORY_SECTION] = out
        Log.info("[bundle] history and data loaded live (verbatim)")
        return True

    if data is not None:
        out["data"] = (
            "not imported: the schema changed, and the data describes a dataset of "
            "the exporter's shape"
            if not kmap.is_identity
            else "not imported: this project runs on other data, and the data is the "
            "exporter's dataset"
        )
        report.warnings.append(f"derived data {out['data']}")
    if history is not None:
        from scidb.project.imported import run_history_dir

        kept_at = run_history_dir(root)
        kept_at.mkdir(parents=True, exist_ok=True)
        for rel, blob in history.items():
            (kept_at / rel).write_bytes(blob)
        (kept_at / "README.txt").write_text(
            "The sender's run history, imported with this project and kept read-only\n"
            "for audit and `scistack verify`. It is NOT in the live database: its\n"
            "derived data was not in the bundle (or the schema changed, or the\n"
            "project runs on other data), and the live database only holds history\n"
            "together with its data. tables.json lists the tables; each\n"
            "<table>.parquet holds its rows.\n",
            encoding="utf-8",
        )
        out["kept_at"] = str(kept_at)
        if kmap.is_identity:
            spec = json.loads(history[table_copy.TABLES_FILE])
            intent = [t for t in INTENT_TABLES if t in spec.get("tables", {})]
            if intent:
                subset = {
                    table_copy.TABLES_FILE: json.dumps(
                        {"tables": {t: spec["tables"][t] for t in intent}, "views": {}}
                    ).encode("utf-8"),
                    **{f"{t}.parquet": history[f"{t}.parquet"] for t in intent},
                }
                if value_rules:
                    table_copy.load(db._duck, subset)
                else:
                    rules = _value_free(list(db.dataset_schema_keys))
                    loaded = table_copy.load(
                        db._duck,
                        subset,
                        keep={t: c for t, (c, _) in rules.items() if c},
                        clear={t: cols for t, (_, cols) in rules.items() if cols},
                    )
                    left_out = _value_rules_left_out(loaded)
                    out["value_rules_left_out"] = left_out
                    warning = _value_rules_warning(left_out, kept_at)
                    if warning is not None:
                        report.warnings.append(warning)
                        Log.warn(f"[bundle] {warning}")
                out["intent_loaded"] = intent
                _refresh_intent(db)
        else:
            _warn_intent(
                report, manifest,
                f"the project was imported into another schema ({kmap.describe()}) "
                f"and the rules name the exporter's keys",
            )
        Log.info(f"[bundle] run history kept as files in {kept_at}; intent loaded {out['intent_loaded']}")
    report.sections[HISTORY_SECTION] = out
    return False


def _write_import_record(root: Path, bundle_path, manifest: dict, keys: list[str], kmap) -> None:
    """What an import records about where the project came from
    (scidb.project.verify reads the key map from it, whether or not the run
    history was kept as files)."""
    from scidb.project.imported import IMPORT_RECORD, imported_dir

    state = imported_dir(root)
    state.mkdir(parents=True, exist_ok=True)
    record = {
        "bundle": Path(bundle_path).name,
        "exported_at": manifest.get("exported_at"),
        "exporter_schema_keys": list((manifest.get("project") or {}).get("schema_keys") or []),
        "schema_keys": list(keys),
        "key_map": kmap.as_dict(),
        "options": manifest.get("options") or {},
    }
    (state / IMPORT_RECORD).write_text(json.dumps(record, indent=2), encoding="utf-8")
    Log.info(f"[bundle] import record: {state / IMPORT_RECORD}")


def _declaration(project: dict, keys: list, overridden):
    """What the new database is created with: what the recipient typed when
    they overrode the schema (a plain list is one branch; branches are kept),
    else the exporter's tree. A recipient who renames or drops keys states the
    tree they want; nothing is inferred for them."""
    from scifor.schema import SchemaTree, as_tree

    if overridden:
        return as_tree(overridden)
    parents = project.get("schema_parents")
    if not parents:
        return keys
    return SchemaTree.from_parents(keys, parents)


def _branches_of(project: dict, keys: list) -> list:
    """The exporter's declaration as one list per branch."""
    from scifor.schema import SchemaTree

    parents = project.get("schema_parents")
    if not parents or not keys:
        return [list(keys)] if keys else []
    return SchemaTree.from_parents(keys, parents).paths()


def _default_open_db(db_path: Path, schema_keys: list[str]):
    """The new database, opened WITHOUT starter rows (plan D13): the bundle's
    rows load into empty tables (``table_copy.load`` refuses non-empty ones)."""
    from scidb import configure_database

    return configure_database(db_path, schema_keys, starter_rows=False)


def import_project(
    bundle_path: "Path | str",
    target_root: "Path | str",
    *,
    providers: "list[SectionProvider] | None" = None,
    schema_keys: "list | None" = None,
    key_map: "dict[str, str | None] | None" = None,
    path_roots: "dict[str, str] | None" = None,
    import_history: bool = True,
    value_rules: bool = True,
    open_db: "Callable[[Path, list[str]], Any] | None" = None,
) -> ImportReport:
    """Make a NEW project at *target_root* from the bundle.

    *schema_keys* overrides the exporter's (default: the manifest's).
    *value_rules* False says the project will run on OTHER data than the
    exporter's: the dataset rules naming the exporter's values (marks and
    exclusions at a subject, declared key values; :func:`_value_free`) are
    left out, warned and kept in the imported run history, and derived data is not
    imported. Rules naming only keys (key types, shared / per parent) still
    go live.
    *open_db(db_path, schema_keys)* creates and opens the database WITHOUT
    starter rows (``configure_database(..., starter_rows=False)``; plan D13);
    the GUI passes ``headless.open_for_import`` (no code discovered, no
    root-pipeline seed). A section the
    bundle carries but no provider was given for is reported, not dropped
    silently.
    """
    from scifor.project.config import config_path_at

    from scidb.project.init import init_project

    bundle = read_bundle(bundle_path)
    manifest = bundle.manifest
    project = manifest.get("project") or {}
    root = Path(target_root).resolve()
    from scifor.schema import SchemaTree, as_tree

    if schema_keys:
        try:
            keys = list(as_tree(schema_keys).keys)
        except ValueError as e:
            raise BundleError(str(e)) from e
    else:
        keys = list(project.get("schema_keys") or [])
    if not keys:
        raise BundleError("no schema keys: the bundle records none and none were given")
    from scidb.project.schema_map import KeyMap, MapReport

    try:
        kmap = KeyMap.auto(list(project.get("schema_keys") or []), keys, key_map)
    except ValueError as e:
        raise BundleError(str(e)) from e
    map_report = MapReport()
    db_name = project.get("database") or f"{project.get('package') or 'project'}.duckdb"
    db_path = root / db_name

    existing = [p for p in (config_path_at(root), db_path) if p.exists()]
    if existing or (root.is_dir() and any(root.glob("*.duckdb"))):
        raise BundleError(
            f"{root} already holds a SciStack project ({existing or 'a database'}); "
            f"import makes a NEW project. Choose an empty or new folder."
        )
    Log.info(f"[bundle] import_project: {bundle_path} -> {root} (schema {keys}, "
             f"history={import_history}, value_rules={value_rules})")

    report = ImportReport(
        root=root, db_path=db_path, package=project.get("package") or "", schema_keys=keys
    )

    # Config first, so init fills in only what the bundle did not carry.
    root.mkdir(parents=True, exist_ok=True)
    _write_import_record(root, bundle_path, manifest, keys, kmap)
    config_files = bundle.sections.get(CONFIG_SECTION, {})
    if "scistack.toml" in config_files:
        _write_config(
            config_path_at(root), config_files["scistack.toml"], kmap, project.get("root"),
            map_report,
        )
        report.created.append(config_path_at(root))

    by_name = {p.name: p for p in providers or []}
    builtin = {CONFIG_SECTION, ENV_SECTION, HISTORY_SECTION, DATA_SECTION, WHEELHOUSE_SECTION, LOGS_SECTION}
    for name, files in bundle.sections.items():
        if name not in builtin and name not in by_name:
            msg = f"section {name!r} ({len(files)} file(s)) has no importer here; not imported"
            report.warnings.append(msg)
            Log.warn(f"[bundle] {msg}")

    def _run(phase: str, ctx: ImportContext) -> None:
        for name, files in bundle.sections.items():
            provider = by_name.get(name)
            if provider is None or getattr(provider, "phase", PHASE_DATABASE) != phase:
                continue
            report.sections[name] = provider.import_(ctx, files) or {}
            Log.info(f"[bundle] imported section {name} ({phase}): {report.sections[name]}")

    # Files: the code, before init, so the new project's package IS the
    # exporter's (a copy) and init only fills in what is missing.
    _run(PHASE_FILES, ImportContext(root=root, db=None, db_path=db_path, schema_keys=keys,
                                    manifest=manifest, key_map=kmap, map_report=map_report))
    report.sections["path_inputs"] = _rewrite_path_inputs(
        root, kmap, path_roots or {}, map_report, manifest,
    )

    env_files = bundle.sections.get(ENV_SECTION, {})
    from scidb.project.imported import ENVIRONMENT_FILE, LOGS_DIR, WHEELHOUSE_DIR, imported_dir

    state = imported_dir(root)
    if ENV_FILE in env_files:
        # Kept with the project: the install (after trust, a separate step:
        # scidb.project.environment.install_project_requirements) reads it from here.
        state.mkdir(parents=True, exist_ok=True)
        (state / ENVIRONMENT_FILE).write_bytes(env_files[ENV_FILE])
        env_report = check_environment(root, json.loads(env_files[ENV_FILE]))
        report.sections[ENV_SECTION] = env_report
        if env_report["install"]:
            report.warnings.append(
                f"dependencies missing or at another version than the exporter's: "
                f"{env_report['install']}"
            )

    logs = bundle.sections.get(LOGS_SECTION, {})
    if logs:
        # The exporter's logs, for whoever debugs what the exporter saw: kept
        # whether or not the history was imported, never mixed into this
        # project's own logs.
        folder = state / LOGS_DIR
        folder.mkdir(parents=True, exist_ok=True)
        for rel, blob in logs.items():
            (folder / rel).write_bytes(blob)
        report.sections[LOGS_SECTION] = {"kept_at": str(folder), "files": sorted(logs)}
        Log.info(f"[bundle] sender's logs kept in {folder}: {sorted(logs)}")

    wheels = bundle.sections.get(WHEELHOUSE_SECTION, {})
    if wheels:
        house = state / WHEELHOUSE_DIR
        house.mkdir(parents=True, exist_ok=True)
        for rel, blob in wheels.items():
            (house / rel).write_bytes(blob)
        index = json.loads(wheels.get(WHEELHOUSE_INDEX, b"{}"))
        report.sections[WHEELHOUSE_SECTION] = {
            "dir": str(house),
            "wheels": sorted(k for k in wheels if k.endswith(".whl")),
            "missing": index.get("missing", []),
        }
        Log.info(f"[bundle] wheelhouse written to {house}: {report.sections[WHEELHOUSE_SECTION]}")

    init = init_project(root, name=project.get("package") or None)
    report.package = init.package
    report.created += [p for p in init.created if p not in report.created]
    report.warnings += init.warnings

    db = (open_db or _default_open_db)(db_path, _declaration(project, keys, schema_keys))
    report.created.append(db_path)

    history_live = _import_history_and_data(
        bundle, db, root, kmap, import_history, manifest, report, value_rules
    )
    _run(PHASE_DATABASE, ImportContext(root=root, db=db, db_path=db_path, schema_keys=keys,
                                       manifest=manifest, key_map=kmap, map_report=map_report,
                                       history_live=history_live))
    report.sections["schema"] = {
        "exporter": list(project.get("schema_keys") or []),
        "recipient": keys,
        "key_map": kmap.as_dict(),
        **map_report.to_dict(),
    }
    if not kmap.is_identity:
        report.warnings.append(
            f"imported into another schema ({kmap.describe()}): "
            f"{len(map_report.dropped)} reference(s) dropped, "
            f"{len(map_report.flagged)} flagged for review"
        )

    for w in report.warnings:
        Log.warn(f"[bundle] import: {w}")
    Log.info(
        f"[bundle] import_project done: {root} package={report.package} "
        f"sections={sorted(report.sections)} warnings={len(report.warnings)}"
    )
    return report


def preview(
    bundle_path: "Path | str", *, providers: "list[SectionProvider] | None" = None
) -> dict:
    """What an import dialog needs to know before asking anything: the
    exporter's package and schema, the export options, the sections, the
    PathInputs (so the user can give their own roots) and the environment
    check. Nothing is written outside a temporary folder and no code runs:
    the config and the "files"-phase sections are unpacked there, exactly as
    :func:`import_project` would unpack them, and read back.

    JSON-serialisable; the CLI's ``bundle-info --json`` and the GUI's import
    command show this dict."""
    import tempfile

    from scifor.project.config import config_path_at

    from scidb.project.schema_map import KeyMap, MapReport

    bundle = read_bundle(bundle_path)
    manifest = bundle.manifest
    project = manifest.get("project") or {}
    keys = list(project.get("schema_keys") or [])
    kmap = KeyMap.auto(keys, keys)
    out: dict = {
        "path": str(Path(bundle_path).resolve()),
        "package": project.get("package"),
        "schema_keys": keys,
        # The exporter's branches in the text form the import prompt shows
        # ("brand, category, item; brand, location, person"); a bundle with no
        # stored parents is one branch.
        "schema_branches": _branches_of(project, keys),
        "database": project.get("database"),
        "exported_root": project.get("root"),
        "options": manifest.get("options") or {},
        "sections": {
            name: {"files": len(files), "bytes": sum(len(d) for d in files.values())}
            for name, files in sorted(bundle.sections.items())
        },
        "has_history": HISTORY_SECTION in bundle.sections,
        "has_data": DATA_SECTION in bundle.sections,
        # Rules naming the exporter's values (None: a bundle from before
        # 2026-11-08 did not count them); the dialog asks "same data?" on them.
        "value_rule_rows": manifest.get("value_rule_rows"),
        "path_inputs": [],
        # The data folders to ask for, each once: ``was`` the exporter's folder
        # (when included), ``here`` what this computer already has under the name.
        "roots": [],
        "environment": None,
    }
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        config_files = bundle.sections.get(CONFIG_SECTION, {})
        if "scistack.toml" in config_files:
            _write_config(
                config_path_at(root), config_files["scistack.toml"], kmap, project.get("root"),
                MapReport(),
            )
        ctx = ImportContext(root=root, db=None, db_path=root / "preview.duckdb",
                            schema_keys=keys, manifest=manifest, key_map=kmap,
                            map_report=MapReport())
        for provider in providers or []:
            files = bundle.sections.get(provider.name)
            if files is not None and getattr(provider, "phase", PHASE_DATABASE) == PHASE_FILES:
                provider.import_(ctx, files)
        found = _declared_path_inputs(root)
        if found is not None:
            from scifor.project.machine import machine_config

            _placed, roots = _placed_arms(found[2], project)
            folders, here = manifest.get("data_folders") or {}, machine_config().roots
            out["roots"] = [
                {
                    "name": name,
                    "path_inputs": r["path_inputs"],
                    "templates": list(dict.fromkeys(
                        a["template"] for n in r["path_inputs"] for a in _placed[n]
                    )),
                    "was": r["was"] or folders.get(name),
                    "here": here.get(name),
                }
                for name, r in roots.items()
            ]
            out["path_inputs"] = [
                {
                    "name": name,
                    "templates": [a["template"] for a in arms],
                    "root_folders": sorted({a["root_folder"] for a in arms if a["root_folder"]}),
                }
                for name, arms in sorted(found[2].items())
            ]
        env_files = bundle.sections.get(ENV_SECTION, {})
        if ENV_FILE in env_files:
            out["environment"] = check_environment(root, json.loads(env_files[ENV_FILE]))
    Log.info(
        f"[bundle] preview {bundle_path}: package={out['package']!r} schema={keys} "
        f"sections={sorted(out['sections'])} path_inputs={[p['name'] for p in out['path_inputs']]}"
    )
    return out


def describe(bundle: Bundle) -> str:
    """One line per section, for CLI output and logs."""
    out = io.StringIO()
    project = bundle.manifest.get("project") or {}
    out.write(
        f"package {project.get('package')!r}, schema {project.get('schema_keys')}, "
        f"options {bundle.manifest.get('options')}\n"
    )
    for name, files in sorted(bundle.sections.items()):
        out.write(f"  {name}: {len(files)} file(s), {sum(len(d) for d in files.values())} bytes\n")
    return out.getvalue()
