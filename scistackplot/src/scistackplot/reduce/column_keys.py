"""Keys derived from a table-valued variable's column names: the ONE owner
(plan-layer-group-by-and-colour-by, stage 4f).

``JointAngles`` is saved as a table with columns ``LHIP, RHIP, LKNEE, …``.
The joint and the side are in the column NAMES, not in the schema. A plot
states them once (``PlotSpec.column_keys``)::

    {"JointAngles": {"Joint": {"LHIP": "HIP", "RHIP": "HIP", "LKNEE": "KNEE", …},
                     "Side":  {"LHIP": "L",   "RHIP": "R",   "LKNEE": "L", …}}}

and :func:`apply_column_keys` gives every row of that variable's table a
``Joint`` and a ``Side`` column, declared as plain factors with a depth. From
there nothing downstream knows they were derived: ``roles.hierarchy_keys``
lists them, so each is a figure level, a chip in a layer's Group by, a Colour
by and a row of the Grouping order, exactly as a joined recorded variable is.
Another variable shares a key by defining one of the same NAME (the identity
mapping ``{"HIP": "HIP", …}`` when its columns already are the levels).

The column factor itself stays. Under a figure level it is no longer one
panel per column: it is averaged within each mark, like any key a layer's
Group by leaves out (``roles.figure_level_roles``). With ``Joint`` and
``Side`` both in play each mark holds one column, so nothing is averaged;
leave ``Side`` out and LHIP is averaged with RHIP, which is what leaving a
key out means.

Log lines start with ``[column_keys]``.
"""

from __future__ import annotations

from dataclasses import replace

from scistacklog import Log

from ..model.table import FactorInfo, LongTable

LAYER = "scistackplot"


def derived_fields(table: LongTable) -> set[str]:
    """The field factors of ``table`` that keys were derived from."""
    return {f.derived_from for f in table.factors if f.derived_from}


def apply_column_keys(
    table: LongTable, keys: "dict[str, dict[str, str]] | None", variable: str
) -> tuple[LongTable, list[str]]:
    """``table`` with one factor column per derived key, and the notes to
    show on the layer. ``keys`` is ``{key name: {column: level}}`` for THIS
    variable (None / empty: the table itself).

    * A column a key gives no level is left out of the plot, with a note
      naming it: a row with no ``Joint`` belongs to no figure per Joint.
    * A key whose name is already a column of the table (a schema key, a
      joined variable) is refused with a note; the others still apply.
    * A variable with no columns (one value per record) is noted and left
      as it is.
    """
    if not keys:
        return table, []
    fields = table.field_factors
    if not fields:
        note = (
            f"{variable} is not a table of several columns, so it has no column names "
            f"to read {', '.join(keys)} from."
        )
        Log.warn("[column_keys] %s", note, layer=LAYER)
        return table, [note]
    field = fields[0]
    frame = table.frame.copy()
    column = frame[field.name].astype(str)
    present = list(dict.fromkeys(column))
    deepest = max((d for d in table.factor_depths.values()), default=0)
    notes: list[str] = []
    infos = list(table.factors)
    added: list[str] = []
    for key, mapping in keys.items():
        if key in frame.columns:
            note = f"{key} is already a key of {variable}: the key from its column names is not used."
            notes.append(note)
            Log.warn("[column_keys] %s", note, layer=LAYER)
            continue
        mapping = {str(name): str(level) for name, level in mapping.items()}
        frame[key] = column.map(mapping)
        levels = list(dict.fromkeys(mapping[name] for name in present if name in mapping))
        infos.append(
            FactorInfo(name=key, levels=levels, depth=deepest + 1 + len(added), derived_from=field.name)
        )
        added.append(key)
        unmapped = [name for name in present if name not in mapping]
        if unmapped:
            notes.append(
                f"{len(unmapped)} column(s) of {variable} have no {key} and are left out: "
                f"{', '.join(unmapped[:6])}{'…' if len(unmapped) > 6 else ''}."
            )
    if not added:
        return table, notes
    kept = frame[added].notna().all(axis=1)
    Log.info(
        "[column_keys] %s: %s from %s (%d column(s)); %d of %d row(s) kept",
        variable, {key: infos[-len(added) + i].levels for i, key in enumerate(added)},
        field.name, len(present), int(kept.sum()), len(frame), layer=LAYER,
    )
    return replace(table, frame=frame[kept].reset_index(drop=True), factors=infos), notes
