"""A derived key: a key the data does not store, read off another key's
levels or off a table's column names (``PlotSpec.derived_keys``; a project's
own are stored by ``scidb.store.derived_keys``).

    Muscle      from column names: {LHAM: HAM, RHAM: HAM, LRF: RF, RRF: RF}
    Cohort      from subject:      {s01: young, s02: young, s03: old}

``reduce.derived_keys`` is the one owner of what a definition DOES to a
table. This module is only the value and its two dict forms.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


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
    """

    source: str | None = None
    levels: Mapping[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"source": self.source, "levels": dict(self.levels)}

    @classmethod
    def from_dict(cls, raw: "Mapping[str, Any] | None") -> "DerivedKey":
        raw = raw or {}
        source = raw.get("source")
        return cls(
            source=str(source) if source not in (None, "") else None,
            levels={str(level): str(derived) for level, derived in (raw.get("levels") or {}).items()},
        )

    @property
    def from_columns(self) -> bool:
        return self.source is None


def merged(
    project: "Mapping[str, DerivedKey] | None", own: "Mapping[str, DerivedKey] | None"
) -> dict[str, DerivedKey]:
    """The definitions in effect: the project's, with the plot's own winning
    by NAME (an override replaces the whole definition, an empty one switches
    the key off). The project's order first, then the plot's new names."""
    out = dict(project or {})
    out.update(own or {})
    return out
