"""
THE recorded name of a pipeline function.

A function from a SciStack LIBRARY the project uses is named
``<package>.<function>`` (``preprocessing.filter_emg``); the project's own
code keeps its bare name. Decided 2026-10-08 (``docs/claude/portability.md``,
"Reusing code"): two libraries can then each have a ``filter`` and the canvas
and the run history say which one ran.

**Why it lives here.** The name is recorded at run time
(``_invocation.function_name``, the call site, node state lookups). If only
the GUI qualified it, a script calling ``for_each(preprocessing.filter_emg,
...)`` would record ``filter_emg`` while the GUI recorded
``preprocessing.filter_emg`` -- the same function under two names, the
failure ``library-function-name-identity.md`` documents for library
functions. So every recording site and the GUI registry ask
:func:`function_name`.

**Which packages are libraries -- opt-in, never guessed.** A package is a
library when the project lists it under ``packages`` in ``scistack.toml``,
its FOLDER is one the project can see (``libs/<name>/``, or a library
folder inside a ``modules`` folder: ``scifor.project.discovery.authored_library_dirs``),
or it advertises a ``scistack.plugins`` entry point, and it is not the
project's own package (``scifor.project.discovery.own_package_dir``). "Anything
installed" would be wrong: stubs and wrappers built inside SciStack's own
packages (a MATLAB proxy, ``state.py``'s stub) carry the user function's
name and SciStack's module.

**A library the project AUTHORS is a library like any other**
(``.claude/plan-library-fork-chain.md`` R1): Share as library and Make my own
copy write it to ``<root>/libs/<name>/`` and list it under ``packages``, so
its functions are ``<name>.fn``. Whether a listed library is authored here is
DERIVED (:func:`authored_libraries`), never stored.

A name that already contains a dot is already qualified (the GUI's
library-function wrapper, ``library_functions.with_qualified_name``) and is
returned as it is.
"""

from __future__ import annotations

import importlib.metadata
import inspect
import time

from scistacklog import Log

from .discovery import authored_library_dirs, library_dir_conflicts, own_package_dir
from .config import read_scistack_section
from .root import project_root
from .schema_order import locate_config

ENTRY_POINT_GROUP = "scistack.plugins"

#: Seconds the library set is cached: it is read on every recorded run, and
#: the config read and entry-point scan are not free.
LIBRARY_TTL = 5.0

_cache: dict[str, tuple[float, frozenset[str]]] = {}
_authored_cache: dict[str, frozenset[str]] = {}


def clear_cache() -> None:
    """Forget the cached library set (tests, a project switch)."""
    _cache.clear()
    _authored_cache.clear()


def _entry_point_packages() -> set[str]:
    try:
        eps = importlib.metadata.entry_points(group=ENTRY_POINT_GROUP)
    except TypeError:  # pragma: no cover - Python < 3.10 API
        eps = importlib.metadata.entry_points().get(ENTRY_POINT_GROUP, [])
    return {ep.value.split(":")[0].split(".")[0] for ep in eps}


def library_packages() -> frozenset[str]:
    """Top-level import names of the libraries THIS project uses."""
    root = project_root()
    key = str(root)
    now = time.monotonic()
    hit = _cache.get(key)
    if hit is not None and now - hit[0] < LIBRARY_TTL:
        return hit[1]

    packages: set[str] = set()
    config = locate_config()
    if config is not None:
        listed = (read_scistack_section(config) or {}).get("packages") or []
        packages |= {str(p).split(".")[0] for p in listed if isinstance(p, str) and p}
    try:
        packages |= _entry_point_packages()
    except Exception as e:  # never let naming fail a run
        Log.warn(f"[names] could not read {ENTRY_POINT_GROUP} entry points: {e}")
    # A library FOLDER the project can see (libs/<name>/, or one inside a
    # `modules` folder) is used without being listed: finding it is the step.
    packages |= {n for n, _ in authored_library_dirs(root)}
    # A library found in two folders is used from neither, listed or not:
    # which copy would run is exactly what the user has to decide.
    packages -= set(library_dir_conflicts(root))
    own = own_package_dir(root)
    if own is not None:
        packages.discard(own[0])

    result = frozenset(packages)
    if hit is None or hit[1] != result:
        Log.info(f"[names] library packages for {root}: {sorted(result) or 'none'}")
    _cache[key] = (now, result)
    return result


def authored_libraries() -> frozenset[str]:
    """The libraries of THIS project (:func:`library_packages`) that it
    AUTHORS: those found as a FOLDER (``<root>/libs/<name>/``, or inside a
    ``modules`` folder)
    (``scifor.project.discovery.authored_library_dirs``). Derived from the two
    owners every time -- no stored flag, no second list. Their pipelines are
    editable here (``scistack_gui.stores.library_lock``) and never re-synced over
    the canvas (``library_service.sync_libraries``)."""
    root = project_root()
    result = frozenset(library_packages() & {n for n, _ in authored_library_dirs(root)})
    key = str(root)
    if _authored_cache.get(key) != result:
        Log.info(f"[names] authored libraries of {root}: {sorted(result) or 'none'}")
        _authored_cache[key] = result
    return result


def library_of(fn) -> "str | None":
    """The library *fn* comes from, or ``None`` for the project's own code
    (and anything that is not a library function)."""
    try:
        inner = inspect.unwrap(fn)
    except ValueError:  # pragma: no cover - a cyclic __wrapped__
        inner = fn
    module = getattr(inner, "__module__", None) or ""
    top = module.split(".")[0]
    if top and top in library_packages():
        return top
    return None


def function_name(fn) -> str:
    """THE name a run of *fn* is recorded under, and the GUI shows."""
    inner = getattr(fn, "fcn", fn)  # a legacy wrapper's payload
    name = getattr(inner, "__name__", None) or getattr(fn, "__name__", None)
    if not name:
        return repr(fn)
    if "." in name:
        return name
    library = library_of(inner)
    return f"{library}.{name}" if library else name
