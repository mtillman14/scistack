"""A derived key: a key the data does not store, read off another key's
levels or off a table's column names (``PlotSpec.derived_keys``; a project's
own are stored by ``scidb.store.derived_keys``).

    Muscle      from column names: {LHAM: HAM, RHAM: HAM, LRF: RF, RRF: RF}
    Cohort      from subject:      {s01: young, s02: young, s03: old}

A COMPARISON key (2026-12-13) has two levels instead, read off whether two
keys agree on each row:

    IpsiContra  MuscleSide compared with side: {equal: Ipsi, differ: Contra}

It is the labelled form of the ``where=`` filter (``PlotSpec.key_matches``):
the filter keeps the rows where the keys agree, the key NAMES both halves so
a plot can colour or split by them. A plot's own only (``PlotSpec.derived_keys``):
the project store does not hold one.

``reduce.derived_keys`` is the one owner of what a definition DOES to a
table. This module is only the value and its two dict forms.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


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

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"source": self.source, "levels": dict(self.levels)}
        if self.compare_with is not None:
            out["compare_with"] = self.compare_with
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
        )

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
        if self.source == self.compare_with:
            return f"{name} compares {self.source} with itself: every row would be the same."
        if name in (self.source, self.compare_with):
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


def merged(
    project: "Mapping[str, DerivedKey] | None", own: "Mapping[str, DerivedKey] | None"
) -> dict[str, DerivedKey]:
    """The definitions in effect: the project's, with the plot's own winning
    by NAME (an override replaces the whole definition, an empty one switches
    the key off). The project's order first, then the plot's new names.

    Only the project's MAPPING keys are in effect everywhere. Its comparison
    keys (a named ``where=``) are a library: a comparison drops the rows that
    lack a side and may read a column that has to be joined, so a plot or a
    design has one only by holding a copy of it (its own entry of that name;
    plan-named-where-filters, stage 3)."""
    out = {name: key for name, key in (project or {}).items() if not key.is_comparison}
    out.update(own or {})
    return out
