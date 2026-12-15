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
a plot can colour or split by them. With ``literal`` the second side is a
text, not a key (``side == "L"``).

Since 2026-12-14 the PROJECT is the only owner of a definition a person
makes (``scidb.store.derived_keys``; .claude/plan-derived-keys-window.md). A
plot names the keys it uses (``PlotSpec.uses``); :func:`in_use` turns those
names into the definitions and joined variables the engine reads. A spec
written by hand may still carry its own (``PlotSpec.derived_keys``).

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


@dataclass(frozen=True)
class ProjectKey:
    """One of a project's derived keys as a plot can use it: a definition
    (``derived``; a column-name, typed or where key), or a recorded variable
    joined in as a key (``grouping``, a ``spec.FactorVariable``; a variable
    key). A source that has a project builds these
    (``ScidbSource.project_keys``)."""

    name: str
    derived: "DerivedKey | None" = None
    grouping: Any = None

    @property
    def reads(self) -> tuple[str, ...]:
        return self.derived.reads if self.derived is not None else ()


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


def in_use(
    project: "Mapping[str, ProjectKey] | None", uses: "list[str] | tuple[str, ...] | None"
) -> "tuple[dict[str, DerivedKey], list[Any], list[str]]":
    """What the names in ``uses`` (``PlotSpec.uses``) stand for: ``(derived
    keys, joined variables, missing)``. THE one statement of which of a
    project's keys a plot has.

    * A key not named is not used: it adds no column, joins nothing and
      drops no row.
    * A key a used where key READS is used with it (``IpsiContra`` needs
      ``MuscleSide`` and ``side`` in the table), whether named or not.
    * A name the project does not have (deleted since) is ``missing``.

    The order is the order of ``uses``, each key after the keys it reads.
    """
    project = project or {}
    keys: dict[str, DerivedKey] = {}
    groupings: list[Any] = []
    missing: list[str] = []
    seen: set[str] = set()

    def take(name: str, asked: bool) -> None:
        if name in seen:
            return
        seen.add(name)
        entry = project.get(name)
        if entry is None:
            # A side that is not a project key is a key of the data.
            if asked:
                missing.append(name)
            return
        for side in entry.reads:
            take(side, False)
        if entry.grouping is not None:
            groupings.append(entry.grouping)
        elif entry.derived is not None:
            keys[name] = entry.derived

    for name in uses or ():
        take(str(name), True)
    return keys, groupings, missing


def relevance(
    project: "Mapping[str, ProjectKey] | None",
    columns: "set[str] | None",
    keys: "set[str] | None",
) -> "dict[str, str | None]":
    """Which of a project's keys can mean anything for ONE plot: ``{name:
    None}`` when the key applies, ``{name: reason}`` when it does not. THE
    one statement of "this key is not this data's" (the key board leaves
    such a key out of "Not used"; user, 2026-12-15: per-muscle keys beside a
    plot of joint angles).

    ``columns`` are the column names of every table-valued variable the
    plot draws, ``keys`` the keys its rows have (schema keys and joined
    columns). None for either means "not known": nothing is ruled out on
    ignorance.

    * a column-name key applies when the plot has one of the columns it names;
    * a typed key applies when its source is a key of the rows, or a
      project key that applies;
    * a where key applies when each key its formula reads does;
    * a variable key is not judged here: whether it can be joined is the
      source's question (``ScidbSource.groupable_variables``).
    """
    project = project or {}
    out: dict[str, str | None] = {}

    def side(name: str, seen: tuple[str, ...]) -> str | None:
        if name in project:
            return of(name, seen)
        if keys is None or name in keys:
            return None
        return f"this data has no key {name}"

    def of(name: str, seen: tuple[str, ...] = ()) -> str | None:
        if name in out:
            return out[name]
        if name in seen:
            return None
        entry = project[name]
        reason: str | None = None
        derived = entry.derived
        if derived is not None and derived.from_columns:
            if columns is not None and not (set(derived.levels) & columns):
                reason = "none of the columns it names is plotted"
        elif derived is not None:
            for read in derived.reads:
                why = side(read, (*seen, name))
                if why is not None:
                    reason = f"it is read from {read}: {why}"
                    break
        out[name] = reason
        return reason

    for name in project:
        of(name)
    return out
