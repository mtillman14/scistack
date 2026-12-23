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
table. The definition itself and the level it gives each row are
``scifor.derived``'s, shared with ``for_each`` (``scidb.Keep``); this module
adds what a plot knows: which of a project's keys it uses, and which apply.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from scifor.derived import COMPARISON_LEVELS, DIFFER, EQUAL, DerivedKey, where_key

__all__ = [
    "COMPARISON_LEVELS",
    "DIFFER",
    "EQUAL",
    "DerivedKey",
    "ProjectKey",
    "in_use",
    "relevance",
    "where_key",
]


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
