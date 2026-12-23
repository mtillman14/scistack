"""A derived key's definition, and what level it gives each row.

    joint_side        from column names:    {LHIP: L, RHIP: R}
    Cohort            from subject:         {s01: young, s02: old}
    joint_laterality  joint_side == side:   {equal: Ipsi, differ: Contra}

THE one statement of both. Two readers apply it: ``scistackplot`` (a key as a
column of a plot's table, ``scistackplot.reduce.derived_keys``) and ``scidb``
(a key that keeps part of a ``for_each`` input, ``scidb.run.keep_input``), so
a key means the same rows in a figure and in a run. It lives here because
both depend on ``scifor`` and neither may import the other.

Pure: tables in, a column out. What a reader does with a row that has no
level (leave it out, blank it, say so) is the reader's.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import pandas as pd


#: The two source "levels" of a comparison key's ``levels`` mapping: the rows
#: where its two keys agree, and the rows where they differ. In this order
#: they are the key's level order, so the "equal" label takes the first colour.
EQUAL = "equal"
DIFFER = "differ"
COMPARISON_LEVELS = (EQUAL, DIFFER)


@dataclass(frozen=True)
class DerivedKey:
    """One derived key's definition.

    ``source`` is the key whose levels are mapped (a schema key, or a
    variable the plot groups by), or None for the COLUMN NAMES of a
    table-valued variable. A column-name key belongs to no one variable: it
    applies to every variable that has a column it names.

    ``levels`` maps a source level (or column name) to the derived level. A
    level it does not name has no derived level: its rows are left out. An
    EMPTY mapping applies to nothing, which is how a plot switches off a key
    its project defines.

    ``compare_with`` makes it a COMPARISON key: each row's level is read off
    whether ``source`` and ``compare_with`` (two keys of the table; either
    may itself be derived, or a joined column) hold the same text there.
    ``levels`` then has at most the two entries of :data:`COMPARISON_LEVELS`:
    ``{"equal": "Ipsi", "differ": "Contra"}``. An outcome given no label is
    left out, like any level a mapping does not name.
    """

    source: str | None = None
    levels: Mapping[str, str] = field(default_factory=dict)
    compare_with: str | None = None
    #: ``compare_with`` is a TEXT the source's level is compared with
    #: (``side == "L"``), not a second key.
    literal: bool = False

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"source": self.source, "levels": dict(self.levels)}
        if self.compare_with is not None:
            out["compare_with"] = self.compare_with
        if self.literal:
            out["literal"] = True
        return out

    @classmethod
    def from_dict(cls, raw: "Mapping[str, Any] | None") -> "DerivedKey":
        raw = raw or {}
        source = raw.get("source")
        other = raw.get("compare_with")
        return cls(
            source=str(source) if source not in (None, "") else None,
            levels={str(level): str(derived) for level, derived in (raw.get("levels") or {}).items()},
            compare_with=str(other) if other not in (None, "") else None,
            literal=bool(raw.get("literal")) and other not in (None, ""),
        )

    @property
    def reads(self) -> tuple[str, ...]:
        """The keys this definition is read from (none for column names)."""
        sides = (self.source, None if self.literal else self.compare_with)
        return tuple(side for side in sides if side is not None)

    @property
    def is_comparison(self) -> bool:
        """Whether the levels are read off two keys agreeing, not off one
        key's levels."""
        return self.compare_with is not None

    @property
    def from_columns(self) -> bool:
        return self.source is None and not self.is_comparison

    def problem(self, name: str) -> str | None:
        """Why this definition of ``name`` cannot be applied, in the rail's
        words, or None. Only a comparison can be malformed here (a mapping's
        rules are the store's, ``scidb.store.derived_keys``)."""
        if not self.is_comparison or not self.levels:
            return None
        if self.source is None:
            return f"{name} compares two keys, and only one ({self.compare_with}) is named."
        if not self.literal and self.source == self.compare_with:
            return f"{name} compares {self.source} with itself: every row would be the same."
        if name in self.reads:
            return f"{name} cannot be compared with itself."
        unknown = [level for level in self.levels if level not in COMPARISON_LEVELS]
        if unknown:
            return (
                f"{name} compares two keys, so its levels are named for "
                f"{' and '.join(COMPARISON_LEVELS)} only, not {', '.join(unknown)}."
            )
        labels = [self.levels[level] for level in COMPARISON_LEVELS if level in self.levels]
        if len(labels) == 2 and labels[0] == labels[1]:
            return f"{name} gives both outcomes the same name ({labels[0]}): nothing would be told apart."
        return None


def where_key(where: Mapping[str, Any], levels: Mapping[str, Any]) -> DerivedKey:
    """A stored where key (``{left, op, right, literal}`` and its outcome
    names ``{"true", "false"}``; ``scidb.store.derived_keys``) as the
    comparison the engine applies. ``!=`` is the same comparison with the
    two outcomes' names exchanged."""
    true, false = levels.get("true"), levels.get("false")
    equal, differ = (true, false) if where.get("op") != "!=" else (false, true)
    named = {outcome: str(label) for outcome, label in ((EQUAL, equal), (DIFFER, differ)) if label}
    return DerivedKey(
        source=str(where["left"]), levels=named,
        compare_with=str(where["right"]), literal=bool(where.get("literal")),
    )


def same_text(left: pd.Series, right: "pd.Series | str") -> pd.Series:
    """Whether the two sides hold the same TEXT on each row (``right`` may be
    one text for every row). THE one statement of "two keys agree"; a row
    missing either side is not told apart here, see :func:`both_known`."""
    if isinstance(right, pd.Series):
        return left.astype(str) == right.astype(str)
    return left.astype(str) == str(right)


def both_known(left: pd.Series, right: "pd.Series | str") -> pd.Series:
    """The rows :func:`same_text` says something about: neither side missing."""
    known = left.notna()
    return known & right.notna() if isinstance(right, pd.Series) else known


def mapped_levels(column: pd.Series, levels: "Mapping[str, str]") -> pd.Series:
    """The derived level of each row of ``column`` (a key's levels, or column
    names), compared as text; missing where the mapping names none."""
    return column.astype(str).map({str(k): str(v) for k, v in levels.items()})


def compared_levels(
    frame: pd.DataFrame, definition: DerivedKey
) -> "tuple[pd.Series, pd.Series, pd.Series]":
    """``(levels, same, known)`` of a comparison key on ``frame``, which has
    every key the definition reads. ``levels`` is the label of the row's
    outcome; missing where a side is missing or the outcome has no label."""
    left = frame[definition.source]
    right = str(definition.compare_with) if definition.literal else frame[definition.compare_with]
    known, same = both_known(left, right), same_text(left, right)
    column = same.map(
        {True: definition.levels.get(EQUAL), False: definition.levels.get(DIFFER)}
    ).astype(object)
    column[~known] = None
    return column, same, known
