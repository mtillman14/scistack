"""Derived keys applied to a table: the ONE owner
(plan-derived-keys-and-group-by-structure, stage A1; it replaced the
per-variable column keys and the combines, both removed 2026-12-12).

A definition (``model.derived.DerivedKey``) reads a key off

* a table-valued variable's COLUMN NAMES (``source`` None): ``JointAngles``
  has columns ``LHIP, RHIP, LKNEE, ...``; ``Joint`` and ``Side`` are in the
  names, not in the schema; or
* another key's LEVELS (``source`` a key): ``Cohort`` from ``subject``,
  ``Phase`` from ``session``.

:func:`apply_derived_keys` gives every row a column per key that applies to
the table, declared as a plain factor with a depth. From there nothing
downstream knows it was derived: ``roles.hierarchy_keys`` lists it, so it is
a figure level, a chip in a layer's Group by, a Colour by and a row of the
Grouping order, exactly as a joined recorded variable is.

Which definitions apply to a table:

* a column-name key applies when the table has columns and the mapping names
  at least one of them (so one ``Joint`` serves every variable with those
  columns, and says nothing about a variable with other columns);
* a key from another key applies when the table has that key and the mapping
  names at least one of its levels;
* a definition with no levels applies to nothing.

The SOURCE stays a key of its own. Leave it out of a layer's Group by and it
is averaged within each derived level (a mean of the source levels' means),
which is what a combine drew. Nothing is averaged by defining a key.

A COMPARISON key (``DerivedKey.compare_with``, 2026-12-13) is read off two
keys of the table instead: ``IpsiContra`` is "Ipsi" on the rows where
``MuscleSide`` and ``side`` hold the same text and "Contra" where they
differ. It is applied AFTER the keys above, so either side may be one of
them. The comparison itself is ``reduction.MatchKeys.same``, which the
``where=`` filter reads too: one statement of "two keys agree". A row
missing either key has no level and is left out, with a note.

Depths: a column-name key nests innermost (columns are inside a record); a
key from another key nests just above its source (a cohort holds subjects);
a comparison key nests just inside the deeper of its two sides (it is
crossed with both). Any can be moved in the plot's Grouping order.

Log lines start with ``[derived_keys]``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Mapping

from scistacklog import Log

from ..model.derived import COMPARISON_LEVELS, DIFFER, EQUAL, DerivedKey
from ..model.table import FactorInfo, LongTable

LAYER = "scistackplot"


def derived_fields(table: LongTable) -> set[str]:
    """The factors of ``table`` that keys were derived from (the first side
    of a comparison key included)."""
    return {f.derived_from for f in table.factors if f.derived_from}


def _listed(names: list[str]) -> str:
    return f"{', '.join(names[:6])}{'…' if len(names) > 6 else ''}"


def apply_derived_keys(
    table: LongTable, keys: "Mapping[str, DerivedKey] | None", variable: str
) -> tuple[LongTable, list[str]]:
    """``table`` with one factor column per derived key that applies to it,
    and the notes to show on the layer. ``keys`` is ``{key name: definition}``
    (None / empty: the table itself).

    * A level (or column) a key gives no derived level is left out of the
      plot, with a note naming it: a row with no ``Joint`` belongs to no
      figure per Joint.
    * A key whose name is already a column of the table (a schema key, a
      joined variable) is refused with a note; the others still apply.
    * A definition that does not apply to this table is skipped silently
      (one debug line): it is some other variable's.
    """
    if not keys:
        return table, []
    fields = table.field_factors
    frame = table.frame.copy()
    depths = table.factor_depths
    deepest = max(depths.values(), default=0)
    notes: list[str] = []
    infos = list(table.factors)
    added: list[str] = []
    per_source: dict[str, int] = {}
    report: dict[str, list[str]] = {}
    for key, definition in keys.items():
        mapping = {str(name): str(level) for name, level in definition.levels.items()}
        if not mapping:
            Log.info("[derived_keys] %s: %s has no levels (switched off)", variable, key, layer=LAYER)
            continue
        if definition.is_comparison:
            continue  # read off the keys this loop adds: applied below
        if definition.from_columns:
            if not fields:
                Log.debug("[derived_keys] %s has no columns: %s does not apply", variable, key, layer=LAYER)
                continue
            source, what = fields[0].name, "column(s)"
        else:
            source, what = definition.source, f"level(s) of {definition.source}"
            if source not in frame.columns or not table.has_factor(source):
                Log.debug("[derived_keys] %s has no %s: %s does not apply", variable, source, key, layer=LAYER)
                continue
        column = frame[source].astype(str)
        present = list(dict.fromkeys(column))
        if not any(name in mapping for name in present):
            Log.debug(
                "[derived_keys] %s: %s names none of its %s (%s): does not apply",
                variable, key, what, _listed(present), layer=LAYER,
            )
            continue
        if key in frame.columns:
            note = f"{key} is already a key of {variable}: the derived key of that name is not used."
            notes.append(note)
            Log.warn("[derived_keys] %s", note, layer=LAYER)
            continue
        frame[key] = column.map(mapping)
        levels = list(dict.fromkeys(mapping[name] for name in present if name in mapping))
        nth = per_source.get(source, 0)
        per_source[source] = nth + 1
        if definition.from_columns:
            depth = deepest + 1 + nth
        else:
            # Just above its source, a later key of the same source inside
            # an earlier one: -1/2, -1/4, -1/8 ...
            depth = depths[source] - 0.5 ** (nth + 1) if source in depths else None
        infos.append(FactorInfo(name=key, levels=levels, depth=depth, derived_from=source))
        added.append(key)
        report[key] = levels
        unmapped = [name for name in present if name not in mapping]
        if unmapped:
            notes.append(
                f"{len(unmapped)} {what if definition.from_columns else 'level(s)'} of "
                f"{variable if definition.from_columns else definition.source} have no {key} "
                f"and are left out: {_listed(unmapped)}."
            )
    for key, definition in keys.items():
        if not definition.is_comparison or not definition.levels:
            continue
        info = _compared(frame, infos, key, definition, variable, notes)
        if info is not None:
            infos.append(info)
            added.append(key)
            report[key] = list(info.levels)
    if not added:
        return table, notes
    kept = frame[added].notna().all(axis=1)
    Log.info(
        "[derived_keys] %s: %s; %d of %d row(s) kept",
        variable,
        {key: (levels, _origin(keys[key])) for key, levels in report.items()},
        int(kept.sum()), len(frame), layer=LAYER,
    )
    return replace(table, frame=frame[kept].reset_index(drop=True), factors=infos), notes


def _origin(definition: DerivedKey) -> str:
    """Where a key's levels are read from, for the log line."""
    if definition.is_comparison:
        return f"from {definition.source} compared with {definition.compare_with}"
    return f"from {definition.source or 'column names'}"


def _compared(
    frame, infos: list[FactorInfo], key: str, definition: DerivedKey, variable: str, notes: list[str]
) -> "FactorInfo | None":
    """A comparison key's column written into ``frame`` (in place: it is the
    caller's copy) and its factor, or None when it does not apply. A reason
    a person can act on is appended to ``notes``.

    * Neither key in the table: some other variable's, skipped (debug).
    * One of the two missing: a note. The usual cause is a column of
      another variable that the plot has not joined.
    * A malformed definition (``DerivedKey.problem``): a note.
    """
    from .reduction import MatchKeys

    left, right = definition.source, definition.compare_with
    problem = definition.problem(key)
    if problem is not None:
        notes.append(problem)
        Log.warn("[derived_keys] %s: %s", variable, problem, layer=LAYER)
        return None
    have = {name: name in frame.columns for name in definition.reads}
    if not any(have.values()):
        Log.debug(
            "[derived_keys] %s has neither %s nor %s: %s does not apply",
            variable, left, right, key, layer=LAYER,
        )
        return None
    if not all(have.values()):
        missing = next(name for name, there in have.items() if not there)
        note = (
            f"{key} compares {left} with {right}, and {variable} has no {missing}: "
            f"{key} is not used. If {missing} is a column of another variable, "
            f"make it a key first (Derived keys, Categorical variables)."
        )
        notes.append(note)
        Log.warn("[derived_keys] %s", note, layer=LAYER)
        return None
    if key in frame.columns:
        note = f"{key} is already a key of {variable}: the derived key of that name is not used."
        notes.append(note)
        Log.warn("[derived_keys] %s", note, layer=LAYER)
        return None
    if definition.literal:
        # Compared as text, like the two-key form (``MatchKeys.same``).
        known = frame[left].notna()
        same = frame[left].astype(str) == str(right)
        right = repr(str(right))  # how the notes and the log say a text
    else:
        pair = MatchKeys(left, right)
        known = pair.known(frame)
        same = pair.same(frame)
    labels = {EQUAL: definition.levels.get(EQUAL), DIFFER: definition.levels.get(DIFFER)}
    column = same.map({True: labels[EQUAL], False: labels[DIFFER]}).astype(object)
    column[~known] = None
    frame[key] = column
    counts = {
        outcome: int((known & (same if outcome == EQUAL else ~same)).sum()) for outcome in COMPARISON_LEVELS
    }
    unknown = int((~known).sum())
    if unknown:
        notes.append(
            f"{unknown} row(s) of {variable} have no {left} or no {right}, so no {key}, and are left out."
        )
    for outcome in COMPARISON_LEVELS:
        if labels[outcome] is None and counts[outcome]:
            notes.append(
                f"{counts[outcome]} row(s) of {variable} where {left} "
                f"{'equals' if outcome == EQUAL else 'differs from'} {right} have no {key} "
                f"(that outcome is not named) and are left out."
            )
    Log.info(
        "[derived_keys] %s: %s = (%s compared with %s): %d %s, %d %s, %d left out (a key missing)",
        variable, key, left, right,
        counts[EQUAL], labels[EQUAL] or "(equal, not named)",
        counts[DIFFER], labels[DIFFER] or "(differ, not named)",
        unknown, layer=LAYER,
    )
    # The level order is equal then differ, present or not in this table,
    # so "Ipsi" takes the same colour in a figure that has no "Contra".
    levels = [labels[outcome] for outcome in COMPARISON_LEVELS if labels[outcome] is not None]
    # Just inside the deeper of its two sides: the key is crossed with both.
    depths = {f.name: f.depth for f in infos if f.depth is not None}
    sides = [depths[name] for name in definition.reads if name in depths]
    taken = sum(1 for f in infos if f.compared_with is not None)
    deepest = max(depths.values(), default=0)
    depth = (max(sides) if len(sides) == len(definition.reads) else deepest) + 0.5 ** (taken + 1)
    return FactorInfo(name=key, levels=levels, depth=depth, derived_from=left, compared_with=right)
