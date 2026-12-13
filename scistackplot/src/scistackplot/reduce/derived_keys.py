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

Depths: a column-name key nests innermost (columns are inside a record); a
key from another key nests just above its source (a cohort holds subjects).
Either can be moved in the plot's Grouping order.

Log lines start with ``[derived_keys]``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Mapping

from scistacklog import Log

from ..model.derived import DerivedKey
from ..model.table import FactorInfo, LongTable

LAYER = "scistackplot"


def derived_fields(table: LongTable) -> set[str]:
    """The factors of ``table`` that keys were derived from."""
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
    if not added:
        return table, notes
    kept = frame[added].notna().all(axis=1)
    Log.info(
        "[derived_keys] %s: %s; %d of %d row(s) kept",
        variable,
        {key: (levels, f"from {keys[key].source or 'column names'}") for key, levels in report.items()},
        int(kept.sum()), len(frame), layer=LAYER,
    )
    return replace(table, frame=frame[kept].reset_index(drop=True), factors=infos), notes
