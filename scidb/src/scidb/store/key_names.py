"""THE owner of "is this the same name" and "who already has this name".

A schema key, a derived key and a Parameter can each become a column of one
table (a plot's frame, a variable's view), and DuckDB compares column names
ignoring case. So across those three a name means one thing, compared the way
the database compares it (2026-12-15: a schema key ``joint`` was added beside
a derived key ``joint``, and Parameters ``group`` / ``joint`` / ``movement``
beside schema keys of those names; plan-tab-scope-and-conditional-keys.md).

* :func:`fold` / :func:`same_name`: DuckDB's own rule, ASCII letters only
  (``É`` and ``é`` are two names to DuckDB, so they are two names here;
  ``test_key_names.py`` checks this function against DuckDB itself).
* :func:`name_owners`: who holds a name. Consumers: ``derived_keys`` (a new
  derived key), ``schema_keys_change`` (a new or renamed schema key),
  ``scidb.project.entities`` (a declared Parameter), :func:`conflicts`.
* :func:`same_name_pairs`: data columns that differ from a key only by case
  (``RecordStore.long_frame``, ``db_save``). Those are not refused: a
  spreadsheet may well have a ``Group`` column.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.store.sciduck import SciDuck

SCHEMA_KEY = "schema key"
DERIVED_KEY = "derived key"
PARAMETER = "parameter"

_WARNED: set[str] = set()

_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def fold(name: str) -> str:
    """*name* as DuckDB compares column names: ASCII letters lowered, nothing else."""
    return str(name).translate(_ASCII_LOWER)


def same_name(a: str, b: str) -> bool:
    return fold(a) == fold(b)


def same_name_pairs(names: Iterable[str], others: Iterable[str]) -> list[tuple[str, str]]:
    """``(name, other)`` for each of *names* that is one of *others* but for
    case. An exact match is not a pair: that is the same column, and the
    save path's own rule (a schema key is an address, never data)."""
    by_fold = {fold(o): o for o in others}
    return [(n, by_fold[fold(n)]) for n in names if fold(n) in by_fold and by_fold[fold(n)] != n]


def parameter_names_at(root: "Path | str | None" = None) -> list[str]:
    """The Parameters declared in the entities file of the project at *root*
    (default: the current project root); none when there is no such file."""
    from scifor.project.entities_file import entities_path, read_entities_file

    try:
        path = entities_path(root)
        if path is None or not Path(path).is_file():
            return []
        return [p.name for p in read_entities_file(path).parameters]
    except Exception as exc:  # an unreadable file declares nothing here; its own loader reports it
        Log.debug(f"[names] parameters at {root}: not read ({exc!r})")
        return []


def parameter_name_refusal(name: str, schema_keys: "Sequence[str] | None" = None) -> "str | None":
    """Why a Parameter may not be called *name*, or None. THE wording, for
    the entities loader and the GUI's create / rename. *schema_keys*
    defaults to the dataset in use (none configured: nothing conflicts yet)."""
    if schema_keys is None:
        import scifor

        try:
            schema_keys = list(scifor.get_schema() or [])
        except Exception:
            schema_keys = []
    key = next((k for k in schema_keys if same_name(k, name)), None)
    if key is None:
        return None
    Log.info(f"[names] refused: parameter {name!r} is named like the schema key {key!r}")
    return (
        f"a parameter cannot be named like the schema key {key!r}: give it a name of its own "
        f"(for example {name}_name)"
    )


def name_owners(
    duck: "SciDuck",
    name: str,
    *,
    parameters: "Sequence[str] | None" = None,
    root: "Path | str | None" = None,
) -> list[tuple[str, str]]:
    """``(kind, stored name)`` for everything named *name* but for case:
    schema keys, derived keys, then Parameters (*parameters*, or the ones
    declared at *root*)."""
    from scidb.store import derived_keys as dk
    from scidb.store.key_orders import stored_default

    owners = [(SCHEMA_KEY, key) for key in (stored_default(duck) or []) if same_name(key, name)]
    owners += [(DERIVED_KEY, e["name"]) for e in dk.derived_keys(duck) if same_name(e["name"], name)]
    declared = parameter_names_at(root) if parameters is None else parameters
    owners += [(PARAMETER, p) for p in declared if same_name(p, name)]
    return owners


def owner_text(owners: Sequence[tuple[str, str]]) -> str:
    """``a derived key ('joint')``; several joined with "and"."""
    return " and ".join(f"a {kind} ({stored!r})" for kind, stored in owners)


def derived_key_conflicts(db=None, proposed: "Sequence[str]" = ()) -> list[dict]:
    """The derived keys whose name a schema key has, or would have:
    ``[{"name", "schema_key", "proposed"}]``. *proposed* are schema keys a
    pending change would add; ``proposed`` is True for a conflict only they
    cause. What a "rename the derived key" offer lists: renaming the derived
    key is always the fix, because records name the schema key."""
    from scidb.store import derived_keys as dk
    from scidb.store.key_orders import _duck_of, stored_default

    duck = _duck_of(db)
    stored = list(stored_default(duck) or [])
    out: list[dict] = []
    for entry in dk.derived_keys(duck):
        name = entry["name"]
        held = next((k for k in stored if same_name(k, name)), None)
        wanted = next((str(k) for k in proposed if same_name(str(k), name)), None)
        if held is not None or wanted is not None:
            out.append(
                {"name": name, "schema_key": held if held is not None else wanted, "proposed": held is None}
            )
    if out:
        Log.info(f"[names] derived keys named like a schema key: {[(c['name'], c['schema_key']) for c in out]}")
    return out


def conflicts(duck: "SciDuck", *, root: "Path | str | None" = None) -> list[str]:
    """One sentence per name held by more than one of schema keys, derived
    keys and Parameters, each saying what to rename. Logged WARN: a project
    that already conflicts still opens."""
    from scidb.store import derived_keys as dk
    from scidb.store.key_orders import stored_default

    keys = list(stored_default(duck) or [])
    parameters = parameter_names_at(root)
    found: list[str] = []
    for key in keys:
        others = [o for o in name_owners(duck, key, parameters=parameters) if o[0] != SCHEMA_KEY]
        if others:
            found.append(f"schema key {key!r} is also {owner_text(others)}: rename the latter")
    for entry in dk.derived_keys(duck):
        same = [p for p in parameters if same_name(p, entry["name"])]
        if same and not any(same_name(entry["name"], k) for k in keys):
            found.append(f"derived key {entry['name']!r} is also a parameter ({same[0]!r}): rename the parameter")
    for line in found:
        if line not in _WARNED:  # once per process: a GUI opens the database many times
            _WARNED.add(line)
            Log.warn(f"[names] {line}")
    return found
