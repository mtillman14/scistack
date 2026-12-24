"""THE owner of a project's DERIVED KEYS (``_derived_key``).

A derived key is a key the data does not store but a reader can state once:
its levels are read off another key's levels, or off the column names of a
table-valued variable::

    Muscle      from column names: {LHAM: HAM, RHAM: HAM, LRF: RF, RRF: RF}
    MuscleSide  from column names: {LHAM: L,   RHAM: R,   LRF: L,  RRF: R}
    Cohort      from subject:      {s01: young, s02: young, s03: old}

``source`` is the key whose levels are mapped, or ``None`` for column names.
A column-name key belongs to no one variable: it applies to every variable
that has one of the columns it names.

Nothing a record means depends on a derived key. Plots and statistics group
and split by one; a run can keep the part of an input where one has a given
value (``scidb.Keep``), and then the key's definition is part of that run's
identity (:func:`full_definition`). What level a definition gives a row is
``scifor.derived``'s, for all of them; this module only stores definitions.

Rules (they live here and nowhere else):

* a name is not empty, is not a schema key, and is not its own source;
* a mapping names at least one level, and no level or derived level is empty;
* a source, when given, is any key name (a schema key, or a variable a plot
  groups by): it is not checked against the schema, because a plot may
  group by a recorded variable this module cannot see.

Two more kinds are stored in ``_derived_key_definition`` (2026-12-14,
.claude/plan-derived-keys-window.md), one row per key:

* a WHERE key (a named ``where=``): a formula and a name for each outcome::

      IpsiContra  MuscleSide == side      True: Ipsi, False: Contra
      LeftLeg     side != "R"             True: Left, False: Right

  The formula is ``<key> == <key or "text">`` or ``!=`` (:func:`parse_where`,
  THE grammar). Its keys are schema keys or derived keys of the other kinds,
  never another where key, so no definition can depend on itself.
* a VARIABLE key: a recorded categorical variable (``Gender``), or one column
  of a table-valued one (``Demographics.Sex``), used as a key. Its name is
  the column's own name (the variable's when it has one column) unless it is
  given one (``cycle_side`` for ``SegmentedXSENS.side``); the key's name is
  what the column is called in a plot's table and in a where formula.

The project is the ONLY owner of a derived key: a plot or a statistics
design names the ones it uses (``PlotSpec.uses``) and holds no definition.
:func:`kind_of` tells the four kinds apart, for every reader.

Storage is append-only (``.claude/plan-duckdb-owned-state.md`` D1):
``_derived_key__log`` holds one logical row per ``(key_name, level)``; the
view ``_derived_key`` shows the current rows.

Log lines start with ``[derived_keys]``.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any, Mapping

from sciduckdb import append_log

from scidb.model.log import Log
from scidb.store.tables import DERIVED_KEY, DERIVED_KEY_COMPARISON, DERIVED_KEY_DEFINITION

if TYPE_CHECKING:
    from scidb.store.sciduck import SciDuck

TABLE = DERIVED_KEY.name
COMPARISON_TABLE = DERIVED_KEY_COMPARISON.name
DEFINITION_TABLE = DERIVED_KEY_DEFINITION.name

#: The four kinds (:func:`kind_of`).
COLUMNS, TYPED, WHERE, VARIABLE = "columns", "typed", "where", "variable"
#: A where key's two outcomes, as its ``levels`` names them.
TRUE, FALSE = "true", "false"
DEFAULT_OUTCOMES = {TRUE: "True", FALSE: "False"}


class DerivedKeyRefused(ValueError):
    """A derived key was refused: the message names the reason."""


def _duck_of(db) -> "SciDuck":
    """The SciDuck of *db* (a ``DatabaseManager``; the configured one when None)."""
    if db is None:
        from scidb.store.database import get_database

        db = get_database()
    return getattr(db, "_duck", db)


def _rows(duck: "SciDuck", name: "str | None" = None) -> "list[tuple[str, str | None, str, str]]":
    """``[(key_name, source, level, derived)]``, in the order written."""
    if not duck.table_exists(TABLE):
        return []
    where, params = ("WHERE key_name = ? ", [name]) if name is not None else ("", [])
    return duck.fetchall(
        f'SELECT key_name, source, "level", derived FROM {TABLE} {where}ORDER BY key_name, position',  # noqa: S608
        params,
    )


def _retired_comparisons(duck: "SciDuck") -> set[str]:
    """Names stored as comparison keys before 2026-12-14 (their second key
    is a row of ``_derived_key_comparison``). They are not read: a where key
    replaced them, and nothing converts one (beta, user decision). Named
    here so their ``equal`` / ``differ`` rows are not taken for a typed key."""
    if not duck.table_exists(COMPARISON_TABLE):
        return set()
    return {row[0] for row in duck.fetchall(f"SELECT key_name FROM {COMPARISON_TABLE}")}  # noqa: S608


def _definitions(duck: "SciDuck") -> "dict[str, tuple[str, dict]]":
    """``{key_name: (kind, definition)}`` of the where and variable keys."""
    if not duck.table_exists(DEFINITION_TABLE):
        return {}
    rows = duck.fetchall(f"SELECT key_name, kind, definition FROM {DEFINITION_TABLE}")  # noqa: S608
    return {name: (kind, json.loads(definition or "{}")) for name, kind, definition in rows}


def kind_of(entry: "Mapping[str, Any]") -> str:
    """Which of the four kinds a :func:`derived_keys` entry is: ``columns``
    (read off column names), ``typed`` (a key's levels mapped by hand),
    ``where`` or ``variable``. THE one test, for every reader."""
    if entry.get("where") is not None:
        return WHERE
    if entry.get("variable") is not None:
        return VARIABLE
    return COLUMNS if entry.get("source") is None else TYPED


def where_text(where: "Mapping[str, Any]") -> str:
    """A parsed where (``{left, op, right, literal}``) as its formula:
    ``MuscleSide == side``, ``side != "R"``."""
    right = json.dumps(str(where["right"])) if where.get("literal") else str(where["right"])
    return f"{where['left']} {where['op']} {right}"


_NUMBER = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)$")


def parse_where(formula: str, keys: "list[str] | None" = None) -> dict:
    """``formula`` as ``{left, op, right, literal}``. THE grammar of a where
    key::

        <key> == <key>        <key> != <key>
        <key> == "text"       <key> != 'text'      <key> == 3

    One comparison; no ``and`` / ``or``. The right side is a key unless it
    is quoted or a number. With *keys* (the names a formula may use) an
    unknown name is refused, and the message lists what can be used."""
    text = str(formula or "").strip()
    found = re.search(r"==|!=", text)
    if found is None:
        raise _refused(
            f"{text!r} is not a formula: write <key> == <key>, or <key> != \"text\" "
            f"(two equals signs; one comparison)."
        )
    left, op, right = text[: found.start()].strip(), found.group(), text[found.end():].strip()
    if re.search(r"==|!=", right) or re.search(r"\b(and|or)\b", right):
        raise _refused(f"{text!r}: a formula is one comparison (no 'and' / 'or', one == or !=).")
    if not left or not right:
        raise _refused(f"{text!r}: a formula needs something on both sides of {op}.")
    literal = False
    if len(right) >= 2 and right[0] == right[-1] and right[0] in "\"'":
        right, literal = right[1:-1], True
    elif _NUMBER.match(right):
        literal = True
    if keys is not None:
        usable = ", ".join(keys) or "none"
        if left not in keys:
            raise _refused(f"{left!r} is not a key a formula can use. Keys: {usable}.")
        if not literal and right not in keys:
            raise _refused(
                f"{right!r} is not a key a formula can use; put text in quotes ({left} {op} \"{right}\"). "
                f"Keys: {usable}."
            )
    if not literal and left == right:
        raise _refused(f"{text!r} compares {left} with itself: every row would be the same.")
    return {"left": left, "op": op, "right": right, "literal": literal}


def derived_keys(db=None) -> "list[dict]":
    """Every stored derived key, by name. One entry per key, shaped by its
    kind (:func:`kind_of`):

    * columns / typed: ``{name, source, levels}``; ``levels`` is ``{source
      level (or column name): derived level}`` in the order written,
      ``source`` None for column names;
    * where: ``{name, where: {left, op, right, literal}, formula, levels}``;
      ``levels`` names the two outcomes (``{"true": "Ipsi", "false": "Contra"}``);
    * variable: ``{name, variable: {variable, column, variant}}``.
    """
    duck = _duck_of(db)
    retired = _retired_comparisons(duck)
    by_name: dict = {}
    for name, source, level, derived in _rows(duck):
        if name in retired:
            continue
        entry = by_name.setdefault(name, {"name": name, "source": source, "levels": {}})
        entry["levels"][level] = derived
    if retired:
        Log.debug(f"[derived_keys] not read (comparison keys stored before where keys): {sorted(retired)}")
    for name, (kind, definition) in _definitions(duck).items():
        if kind == WHERE:
            where = {k: definition.get(k) for k in ("left", "op", "right", "literal")}
            by_name[name] = {
                "name": name, "where": where, "formula": where_text(where),
                "levels": {TRUE: definition.get(TRUE), FALSE: definition.get(FALSE)},
            }
        elif kind == VARIABLE:
            by_name[name] = {
                "name": name,
                "variable": {
                    "variable": definition.get("variable"),
                    "column": definition.get("column"),
                    "variant": definition.get("variant") or {},
                },
            }
    out = sorted(by_name.values(), key=lambda entry: entry["name"])
    Log.debug(f"[derived_keys] read {len(out)} key(s): {[(e['name'], kind_of(e)) for e in out]}")
    return out


def derived_key(name: str, db=None) -> "dict | None":
    """The stored key *name*, or None."""
    for entry in derived_keys(db):
        if entry["name"] == name:
            return entry
    return None


def levels_of(entry: "Mapping[str, Any]") -> "list[str] | None":
    """The values key *entry* can give, in the order written; None for a
    variable key, whose values are in the data."""
    if kind_of(entry) == VARIABLE:
        return None
    return list(dict.fromkeys(str(v) for v in entry["levels"].values() if v))


def full_definition(name: str, entries: "Mapping[str, dict]") -> dict:
    """Everything that decides which rows and fields key *name* gives which
    value: its definition, with those of the derived keys it reads inside
    (``reads``). What a run that filtered by it records
    (``scidb.provenance.intent``), so a later edit can be told."""
    entry = entries[name]
    kind = kind_of(entry)
    if kind == VARIABLE:
        return {"variable": entry["variable"]}
    if kind == WHERE:
        where = entry["where"]
        read = [where["left"], *([] if where["literal"] else [where["right"]])]
        out: dict = {"where": where, "levels": entry["levels"]}
    else:
        read = [entry["source"]] if kind == TYPED else []
        out = {"source": entry["source"], "levels": entry["levels"]}
    reads = {key: full_definition(key, entries) for key in read if key in entries and key != name}
    return {**out, "reads": reads} if reads else out


def definition_text(definition: "Mapping[str, Any]") -> str:
    """A :func:`full_definition` in a few words, for a log line or a reason:
    ``joint_side == side``."""
    if definition.get("where"):
        return where_text(definition["where"])
    if definition.get("variable"):
        held = definition["variable"]
        return ".".join(str(part) for part in (held["variable"], held.get("column")) if part)
    pairs = ", ".join(f"{level} -> {value}" for level, value in definition["levels"].items())
    return f"{definition.get('source') or 'column names'}: {pairs}"


def problem_of(entry: "Mapping[str, Any]") -> "str | None":
    """Why key *entry* can no longer be read, or None. A variable key stored
    before 2026-12-17 may name a code version by number (``v2``), which names
    nothing now and is never guessed at: the user chooses again (the GUI's
    "Use the current variant", or :func:`set_variable_key`)."""
    from scidb.model.variant import CODE_PIN_PREFIX, normalize_selection
    from scidb.store.db_helpers import numbered_versions

    if kind_of(entry) != VARIABLE:
        return None
    held = entry["variable"]
    for key, value in normalize_selection(held.get("variant")).items():
        if key != CODE_PIN_PREFIX and not key.startswith(f"{CODE_PIN_PREFIX}."):
            continue
        numbered = numbered_versions(value)
        if numbered:
            fn = key[len(CODE_PIN_PREFIX) + 1 :]
            return (
                f"the derived key {entry['name']} reads {held['variable']} at code version "
                f"{', '.join(numbered)}{f' of {fn}' if fn else ''}, and numbered versions no longer exist"
            )
    return None


def _checked_readable(definition: "Mapping[str, Any]", name: str, entries: "Mapping[str, dict]", where: str) -> None:
    """Refuse a filter on key *name* when it, or a key it reads, cannot be
    read (:func:`problem_of`), saying how to repair it."""
    problem = problem_of(entries[name])
    if problem:
        held = entries[name]["variable"]
        column = f", {held['column']!r}" if held.get("column") else ""
        raise _refused(
            f"{where}{problem}. Open Derived keys > Categorical variables > {name} and press "
            f'"Use the current variant", or run '
            f"scidb.set_variable_key({held['variable']!r}{column}, name={name!r})."
        )
    for read, inner in (definition.get("reads") or {}).items():
        _checked_readable(inner, read, entries, where)


def current_definitions(keys: "Mapping[str, str]", db=None, *, context: str = "") -> "dict[str, dict]":
    """``{key: full definition}`` of the filter *keys* (``{key: value}``) as
    the project defines them now. Refuses a key it does not have, and a value
    the key never gives, naming what there is, and one that can no longer be
    read (:func:`problem_of`), before any data is loaded. Never an older
    definition: a key that is gone is an error."""
    entries = {entry["name"]: entry for entry in derived_keys(db)}
    where = f"{context}: " if context else ""
    out = {}
    for key, value in keys.items():
        if key not in entries:
            there = ", ".join(entries) or "none"
            raise _refused(f"{where}this project has no derived key {key!r}. Derived keys: {there}.")
        levels = levels_of(entries[key])
        if levels is not None and str(value) not in levels:
            raise _refused(f"{where}{key} is never {str(value)!r}. Its values: {', '.join(levels)}.")
        out[key] = full_definition(key, entries)
        _checked_readable(out[key], key, entries, where)
    return out


def _schema_keys(duck: "SciDuck") -> list[str]:
    from scidb.store.key_orders import stored_default

    return stored_default(duck) or []


def formula_keys(db=None) -> list[str]:
    """The names a where formula may use: the schema keys, then every
    derived key that is not itself a where key."""
    duck = _duck_of(db)
    return [*_schema_keys(duck), *(e["name"] for e in derived_keys(duck) if kind_of(e) != WHERE)]


def used_by(name: str, db=None) -> list[str]:
    """The where keys whose formula names *name* (so it cannot be deleted
    or renamed while they stand)."""
    return [
        entry["name"]
        for entry in derived_keys(db)
        if kind_of(entry) == WHERE
        and (entry["where"]["left"] == name or (not entry["where"]["literal"] and entry["where"]["right"] == name))
    ]


def _name_checked(duck: "SciDuck", name: str, kind: str) -> str:
    """*name* trimmed, refused when it is empty, a schema key, or a derived
    key of ANOTHER kind (one name, one key)."""
    name = str(name).strip()
    if not name:
        raise _refused("A derived key needs a name.")
    from scidb.store import key_names

    owners = key_names.name_owners(duck, name)
    taken = [o for o in owners if o[0] != key_names.DERIVED_KEY or o[1] != name]
    if any(kind == key_names.SCHEMA_KEY for kind, _ in taken):
        raise _refused(f"{name!r} is a schema key: a derived key needs a name of its own.")
    if taken:
        raise _refused(f"{name!r} is already {key_names.owner_text(taken)}: a derived key needs a name of its own.")
    existing = next((e for e in derived_keys(duck) if e["name"] == name), None)
    if existing is not None:
        other = kind_of(existing)
        mapping = {COLUMNS, TYPED}
        if other != kind and not (other in mapping and kind in mapping):
            raise _refused(f"{name!r} is already a derived key of another kind ({other}).")
    return name


def set_derived_key(
    name: str,
    levels: "Mapping[str, str]",
    *,
    source: "str | None" = None,
    db=None,
) -> dict:
    """Store derived key *name*: *levels* maps each level of *source* (or
    each column name when *source* is None) to the derived level. Replaces
    the whole definition; returns it as stored. (A where key is
    :func:`set_where_key`'s, a variable key :func:`set_variable_key`'s.)"""
    duck = _duck_of(db)
    source = str(source).strip() if source is not None else None
    name = _name_checked(duck, name, COLUMNS if source is None else TYPED)
    if source == "":
        raise _refused("A derived key's source is a key name, or nothing for column names.")
    if source == name:
        raise _refused(f"{name!r} cannot be derived from itself.")
    mapping = {str(level).strip(): str(derived).strip() for level, derived in dict(levels).items()}
    trimmed = {
        str(text) for pair in dict(levels).items() for text in pair if str(text) != str(text).strip()
    }
    if trimmed:
        Log.warn(
            f"[whitespace] derived key {name}: {len(trimmed)} level(s) had surrounding whitespace "
            f"and are stored without it: {sorted(trimmed)[:10]}. A column or key value that is "
            f"stored WITH the whitespace is not matched by them; save that data again."
        )
    if not mapping:
        raise _refused(f"{name!r} needs at least one level.")
    empty = [level for level, derived in mapping.items() if not level or not derived]
    if empty:
        raise _refused(
            f"{name!r}: every level needs a derived level (leave a level out to give it none): {empty}."
        )
    wanted = [
        {"key_name": name, "source": source, "level": level, "derived": derived, "position": i}
        for i, (level, derived) in enumerate(mapping.items())
    ]
    gone = [
        {"key_name": name, "level": level}
        for _name, _source, level, _derived in _rows(duck, name)
        if level not in mapping
    ]
    with duck.transaction("set_derived_key"):
        appended = append_log.append(duck, DERIVED_KEY.log, wanted)
        removed = append_log.remove(duck, DERIVED_KEY.log, gone) if gone else 0
        if name in _retired_comparisons(duck):
            # The name is a mapping key now: the retired second key goes.
            append_log.remove(duck, DERIVED_KEY_COMPARISON.log, [{"key_name": name}])
    stored = {"name": name, "source": source, "levels": mapping}
    Log.info(
        f"[derived_keys] set {name} from {source or 'column names'}: {len(mapping)} level(s) -> "
        f"{sorted(set(mapping.values()))} ({appended} row(s) appended, {removed} removed)"
    )
    return stored


def _store_definition(duck: "SciDuck", name: str, kind: str, definition: dict, label: str) -> None:
    with duck.transaction(label):
        append_log.append(
            duck, DERIVED_KEY_DEFINITION.log,
            [{"key_name": name, "kind": kind, "definition": json.dumps(definition, sort_keys=True)}],
        )


def set_where_key(
    name: str,
    formula: str,
    *,
    true: "str | None" = DEFAULT_OUTCOMES[TRUE],
    false: "str | None" = DEFAULT_OUTCOMES[FALSE],
    db=None,
) -> dict:
    """Store where key *name*: *formula* (:func:`parse_where`) and what the
    rows are called where it holds (*true*) and where it does not (*false*).
    An outcome given no name (None / empty) is left out of every plot that
    uses the key. Replaces the whole definition; returns it as stored."""
    duck = _duck_of(db)
    name = _name_checked(duck, name, WHERE)
    usable = [key for key in formula_keys(duck) if key != name]
    where = parse_where(formula, usable)
    names = {TRUE: str(true or "").strip() or None, FALSE: str(false or "").strip() or None}
    if names[TRUE] is None and names[FALSE] is None:
        raise _refused(f"{name!r}: name at least one of its two outcomes.")
    if names[TRUE] == names[FALSE]:
        raise _refused(f"{name!r} gives both outcomes the same name ({names[TRUE]}): nothing would be told apart.")
    _store_definition(duck, name, WHERE, {**where, **names}, "set_where_key")
    Log.info(f"[derived_keys] set {name} where {where_text(where)}: true -> {names[TRUE]}, false -> {names[FALSE]}")
    return {"name": name, "where": where, "formula": where_text(where), "levels": names}


def set_variable_key(
    variable: str,
    column: "str | None" = None,
    *,
    variant: "Mapping[str, Any] | None" = None,
    name: "str | None" = None,
    db=None,
) -> dict:
    """Store a variable key: the recorded *variable* (or its *column*, for a
    table-valued one) used as a key, read from *variant* (a selection, as a
    plot slot's; empty: every variant). Its *name* is the column's own name
    (the variable's without a column) when none is given. Replaces the whole
    definition of that name; returns it as stored.

    Whether the variable has few enough values to group by is the reader's
    check (the picker that offers it): this module cannot see the data."""
    duck = _duck_of(db)
    variable = str(variable or "").strip()
    column = str(column).strip() if column else None
    if not variable:
        raise _refused("A variable key needs its variable's name.")
    name = _name_checked(duck, str(name or "").strip() or column or variable, VARIABLE)
    definition = {"variable": variable, "column": column, "variant": dict(variant or {})}
    _store_definition(duck, name, VARIABLE, definition, "set_variable_key")
    Log.info(f"[derived_keys] set {name} = variable {variable}{'.' + column if column else ''} (variant {definition['variant'] or 'any'})")
    return {"name": name, "variable": definition}


def _in_use_refusal(name: str, users: list[str], doing: str) -> "DerivedKeyRefused":
    return _refused(
        f"{name!r} is used by the formula of {', '.join(users)}: change or delete "
        f"{'it' if len(users) == 1 else 'them'} before {doing} {name!r}."
    )


def delete_derived_key(name: str, db=None) -> int:
    """Delete derived key *name*; returns how many rows it had (0 when it
    was not stored). Refused while a where key's formula names it."""
    duck = _duck_of(db)
    users = used_by(name, duck)
    if users:
        raise _in_use_refusal(name, users, "deleting")
    rows = [{"key_name": name, "level": level} for _n, _s, level, _d in _rows(duck, name)]
    defined = name in _definitions(duck)
    if not rows and not defined:
        Log.debug(f"[derived_keys] delete {name}: not stored")
        return 0
    with duck.transaction("delete_derived_key"):
        removed = append_log.remove(duck, DERIVED_KEY.log, rows) if rows else 0
        if defined:
            removed += append_log.remove(duck, DERIVED_KEY_DEFINITION.log, [{"key_name": name}])
        if name in _retired_comparisons(duck):
            append_log.remove(duck, DERIVED_KEY_COMPARISON.log, [{"key_name": name}])
    Log.info(f"[derived_keys] deleted {name}: {removed} row(s)")
    return removed


def rename_derived_key(name: str, new_name: str, db=None) -> dict:
    """Derived key *name* stored as *new_name*, the definition unchanged;
    returns it as stored. Every where key whose formula names it is stored
    again with the new name in its formula, in the same transaction (a
    formula never names a key that is not there).

    A plot that uses the key holds its OLD name (``PlotSpec.uses``): it
    stops using it, and shows the name on its key board to be taken out."""
    duck = _duck_of(db)
    entry = derived_key(name, duck)
    if entry is None:
        raise _refused(f"{name!r} is not a derived key.")
    new_name = str(new_name).strip()
    if new_name == name:
        return entry
    kind = kind_of(entry)
    if derived_key(new_name, duck) is not None:
        raise _refused(f"{new_name!r} is already a derived key.")
    new_name = _name_checked(duck, new_name, kind)
    reading = used_by(name, duck)
    users = [e for e in derived_keys(duck) if e["name"] in reading]
    with duck.transaction("rename_derived_key"):
        if kind == WHERE:
            stored = set_where_key(
                new_name, entry["formula"], true=entry["levels"][TRUE], false=entry["levels"][FALSE], db=duck
            )
        elif kind == VARIABLE:
            held = entry["variable"]
            stored = set_variable_key(
                held["variable"], held["column"], variant=held["variant"], name=new_name, db=duck
            )
        else:
            stored = set_derived_key(new_name, entry["levels"], source=entry["source"], db=duck)
        for user in users:
            where = dict(user["where"])
            if where["left"] == name:
                where["left"] = new_name
            if not where["literal"] and where["right"] == name:
                where["right"] = new_name
            set_where_key(
                user["name"], where_text(where), true=user["levels"][TRUE], false=user["levels"][FALSE], db=duck
            )
        delete_derived_key(name, duck)
    Log.info(
        f"[derived_keys] renamed {name} -> {new_name}"
        + (f"; formulas that name it follow: {[u['name'] for u in users]}" if users else "")
    )
    return stored


def _refused(msg: str) -> DerivedKeyRefused:
    Log.warn(f"[derived_keys] refused: {msg}")
    return DerivedKeyRefused(msg)
