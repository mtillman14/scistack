"""Variable units: ``[units]`` in the project config — the ONE owner of its grammar.

A project MAY declare what unit each variable is in, once, for every plot:

.. code-block:: toml

    # scistack.toml
    [units]
    KneeAngle = "deg"
    HipAngle = "deg"
    PeakKneeAngleTime = "s"

Optional, and partial on purpose (layers plan, decision 2026-12-08): a
variable with no entry is "unit unknown", which never blocks anything. Plot
Studio reads it for one question only — may two variables share a panel's
axis? Declared units that DIFFER refuse; anything undeclared is allowed. The
comparison is of the unit TEXT as written (``"deg"`` and ``"degrees"`` differ):
no unit algebra, so there is nothing to get subtly wrong.

Read like ``[colors]``: live, through
:func:`scifor.project.schema_order.locate_config`, content cached on the file's mtime.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable

from scistacklog import Log

from .aliases import _toml_key, _toml_str
from .config import read_scistack_section

#: TOML table holding the declarations, in both config formats.
SECTION = "units"

#: ``{variable name: unit text}``. Plain dict: it crosses into scistackplot.
UnitTable = dict[str, str]

#: ``{config path: (mtime, table)}``, like ``colors._cache``.
_cache: dict[str, tuple[float, UnitTable]] = {}


def normalize(raw: Any) -> UnitTable:
    """The canonical form of a raw ``[units]`` table, WARNing what it drops.

    Never raises — the file is hand-edited. A value that is not text is
    dropped with a WARN; an empty unit (``""``) means "unknown" and is dropped
    quietly.
    """
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        Log.warn(f"[units] [{SECTION}] is not a table — ignoring it.")
        return {}
    table: UnitTable = {}
    for variable, unit in raw.items():
        if isinstance(unit, str):
            if unit.strip():
                table[str(variable)] = unit.strip()
            continue
        Log.warn(
            f"[units] {SECTION}.{_toml_key(str(variable))} is {type(unit).__name__}, "
            f'not unit text like "deg" — ignoring it.'
        )
    return table


def units_in(config: Path) -> UnitTable:
    """The units declared in *config*, cached on its mtime, logged at INFO
    once per read (once per edit of the file)."""
    key = str(config)
    try:
        mtime = config.stat().st_mtime
    except OSError:
        mtime = 0.0
    cached = _cache.get(key)
    if cached is not None and cached[0] == mtime:
        return cached[1]
    section = read_scistack_section(config) or {}
    table = normalize(section.get(SECTION))
    if table:
        Log.info("[units] %s: %s", config, describe(table))
    else:
        Log.info("[units] %s has no [%s] table — every unit is unknown", config, SECTION)
    _cache[key] = (mtime, table)
    return table


def project_units() -> UnitTable:
    """The units for THIS process's project, read live."""
    from .schema_order import locate_config

    config = locate_config()
    if config is None:
        return {}
    return units_in(config)


def clear_cache() -> None:
    """Forget every parsed config. For tests, and for a project switch."""
    _cache.clear()


def describe(table: UnitTable) -> str:
    """One line for the log: ``KneeAngle=deg, PeakTime=s``."""
    return ", ".join(f"{variable}={unit}" for variable, unit in table.items())


def validate(table: UnitTable, *, variables: Iterable[str]) -> list[str]:
    """WARN about entries naming no variable of this dataset (usually a typo).
    Returns the warnings; nothing is refused."""
    names = set(variables)
    warnings = [
        f"[units] {_toml_key(variable)} names no variable of this dataset — it applies "
        f"only if a variable with exactly this name is plotted."
        for variable in table
        if variable not in names
    ]
    for message in warnings:
        Log.warn(message)
    return warnings


def render_units_table(raw: Any) -> str:
    """The ``[units]`` table as TOML text ("" when there is nothing), through
    :func:`normalize` so the file never holds what the reader would drop."""
    table = normalize(raw)
    if not table:
        return ""
    lines = [f"[{SECTION}]"]
    lines.extend(f"{_toml_key(variable)} = {_toml_str(unit)}" for variable, unit in table.items())
    return "\n".join(lines) + "\n"


def with_unit(raw: Any, variable: str, unit: "str | None") -> UnitTable:
    """*raw* with one variable's unit set, or cleared by None/"" — the one
    edit a GUI makes. Returns the normalised table; nothing is written here."""
    table = dict(normalize(raw))
    if unit and unit.strip():
        table[str(variable)] = unit.strip()
    else:
        table.pop(str(variable), None)
    return table
