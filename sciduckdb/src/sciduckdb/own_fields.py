"""Which fields a struct record itself has, when a variable's records differ.

Subject 1's EMG struct holds RVL and LVL, subject 2's RGM and LGM. Both are
rows of one table whose columns are the union, so a row has empty cells for
fields its record never had. An empty cell cannot say that by itself: a saved
NaN is stored as NULL too (docs/claude/null-nan-roundtrip.md). So each row also
stores the list of its record's own fields, in ``__fields``.

THE owner of that column: its name, its type, when a variable has it
(``dtype_meta["own_fields"]``, set only once two records differ), and taking
it back out of a loaded frame. ``storage_column_types`` puts it last among the
stored columns. It is never a data column. No flag = every record has every
column. Rules: docs/claude/variable-column-set.md.
"""

from __future__ import annotations

from typing import Any

import pandas as pd

OWN_FIELDS_COLUMN = "__fields"
OWN_FIELDS_TYPE = "VARCHAR[]"


def has_own_fields(dtype_meta: "dict | None") -> bool:
    """Do this variable's records differ in their fields?"""
    return bool((dtype_meta or {}).get("own_fields"))


def without_own_fields(names) -> list:
    """*names* of a data table's columns, less the hidden one: for a reader
    of the table's own schema."""
    return [n for n in names if n != OWN_FIELDS_COLUMN]


def take_own_fields(df: pd.DataFrame) -> "list[tuple[str, ...]] | None":
    """Remove ``__fields`` from a loaded frame (in place) and return it, one
    tuple of field names per row; None when the frame has no such column."""
    if OWN_FIELDS_COLUMN not in df.columns:
        return None
    return [tuple(str(f) for f in cell) for cell in df.pop(OWN_FIELDS_COLUMN)]


def only_own(record: "dict[str, Any]", fields: "tuple[str, ...]") -> dict:
    """*record* with its own fields only, in the order it was saved."""
    return {f: record[f] for f in fields if f in record}


def names_differing_by_case(names) -> "list[tuple[str, str]]":
    """Pairs of *names* the database takes for one column (``RVL``, ``rvl``)."""
    seen: dict[str, str] = {}
    pairs = []
    for name in dict.fromkeys(map(str, names)):
        first = seen.setdefault(name.casefold(), name)
        if first != name:
            pairs.append((first, name))
    return pairs
