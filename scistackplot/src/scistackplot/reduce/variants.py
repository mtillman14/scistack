"""
Variants: which rows of a variable ONE slot draws.

A layer's slot names a variable and exactly one variant of it
(``model.spec.Slot``): one level per variant axis of the variable. This module
is the single owner of turning that into rows:

* :func:`slot_selection` — the one level each axis takes: a saved plot's
  frozen version beats the slot's own value, which beats the default (the
  latest code; the first parameter value in declared order);
* :func:`narrow_slot` — the rows that selection keeps, with the variant
  columns dropped (one variant is no longer a factor) and the locations that
  were NOT run at it listed, so "Not plotted" can say why;
* :func:`short_label` — a variant as the few words a layer name or a legend
  uses; :func:`distinguishing_label` — only the words that tell one slot
  apart from others of the same variable (a duplicate layer's name).

**"latest" is ONE code version project-wide** (user, 2026-12-09): the newest
version of that function that produced the variable anywhere. A location never
run at it is not drawn from an older version; it is listed as not plotted.
That replaced the per-location "is latest" flag, which silently drew a figure
mixing code versions.

See ``.claude/plan-plot-studio-data-pane-cleanup.md`` and
``docs/claude/plot-layers-and-slots.md``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from scistacklog import Log

from ..model.spec import Slot
from ..model.table import CODE_FACTOR_PREFIX, RUN_FACTOR_PREFIX, LongTable

LAYER = "scistackplot"

#: The value a code axis takes to mean "the newest version of this function
#: that produced the variable anywhere in the project".
LATEST = "latest"


def is_code_axis(column: str) -> bool:
    return column.startswith(CODE_FACTOR_PREFIX)


def is_run_axis(column: str) -> bool:
    return column.startswith(RUN_FACTOR_PREFIX)


def is_function_axis(column: str) -> bool:
    """A code OR run-options axis — the two kinds that belong to a FUNCTION
    rather than to a parameter, and that the source's latest flag answers.

    Every rule below that reads "code axes ..." and means "the axes the
    Variants section owns" tests this rather than :func:`is_code_axis`, so the
    run-options kind inherits the same treatment (answered by the flag, never
    offered again as a factor, reported when spanned) without a second copy of
    each rule. Rules that genuinely concern version *order* stay code-only.
    """
    return is_code_axis(column) or is_run_axis(column)


def function_of_axis(column: str) -> str:
    """The function a code/run axis column names (the column itself otherwise)."""
    for prefix in (CODE_FACTOR_PREFIX, RUN_FACTOR_PREFIX):
        if column.startswith(prefix):
            return column[len(prefix):]
    return column


def version_rank(level: Any, order: Sequence[Any]) -> int:
    """THE order of code versions: ``level``'s place in ``order``, the
    versions **oldest first** as the source lists them (1 is the oldest);
    anything not in it (scidb's ``(n/a)``) ranks 0, below every version.
    Saved-plot thawing compares versions by this too.

    The order is GIVEN, never read off the label: a version is named by its
    code hash (scidb ``code_version_labels``), and a hash has no order. The
    labels were ``v1``/``v2`` until 2026-12-17 and this parsed the number.
    """
    text = str(level)
    for place, known in enumerate(order, start=1):
        if str(known) == text:
            return place
    return 0


def code_order(table: LongTable) -> dict[str, list[str]]:
    """``{code column: its versions, oldest first}`` for ``table``: a code
    axis's ``FactorInfo.levels`` are in that order (the source's contract)."""
    return {
        factor.name: [str(level) for level in factor.levels]
        for factor in table.variant_factors
        if is_code_axis(factor.name)
    }


def _newest_version(column: pd.Series, order: Sequence[Any]) -> Any:
    """The newest version a code column holds, by ``order`` (oldest first),
    or None when it holds none of them.

    Levels outside ``order`` are ignored rather than compared against.
    """
    present = [value for value in column.dropna().astype(str).unique() if version_rank(value, order)]
    if not present:
        return None
    return max(present, key=lambda value: version_rank(value, order))


def selection_mask(frame: pd.DataFrame, selection: dict[str, Any]) -> pd.Series:
    """Rows a RESOLVED selection keeps (:func:`slot_selection`): the single
    definition, public so a count shown in the GUI is measured by the same
    rule the figure applies. A key naming a column the frame lacks is
    ignored (a spec outlives the table it was written against); a bool value
    tests a bool column; a list or tuple is membership (a grouping's pin may
    name several levels, as a list-valued ``scidb.Variant`` kwarg does; a
    slot's never does); anything else compares as text."""
    mask = pd.Series(True, index=frame.index)
    for key, value in selection.items():
        if key not in frame.columns:
            continue
        column = frame[key]
        if isinstance(value, bool):
            mask &= column.fillna(False).astype(bool) == value
        elif isinstance(value, (list, tuple)):
            mask &= column.astype(str).isin([str(v) for v in value])
        else:
            mask &= column.astype(str) == str(value)
    return mask


def pin_latest(
    frame: pd.DataFrame,
    selection: dict[str, Any],
    order: Mapping[str, Sequence[Any]],
) -> dict[str, Any]:
    """``selection`` with every ``"latest"`` on a code axis replaced by that
    axis's newest version in ``frame`` (one version project-wide). The ONE
    resolution of "latest", used for a slot (:func:`slot_selection`) and for a
    grouping or axis-line variable's pin (``ScidbSource._pinned_variant``).

    ``order`` is ``{code column: versions oldest first}`` (:func:`code_order`
    for a table; the source's code axes otherwise): which version is newest
    is the source's to say, never read off the label. A ``"latest"`` the frame
    holds no listed version for is left as given, so it matches nothing and
    says so."""
    out = dict(selection)
    for column, value in selection.items():
        if value == LATEST and is_code_axis(column) and column in frame.columns:
            newest = _newest_version(frame[column], order.get(column, ()))
            if newest is not None:
                out[column] = newest
            else:
                Log.debug(
                    "[layers] %s: 'latest' names none of %s in this frame; left as given",
                    column, list(order.get(column, ())), layer=LAYER,
                )
    return out


def slot_selection(table: LongTable, slot: Slot) -> dict[str, str]:
    """``{variant column: level}`` for EVERY variant axis of ``table``: the one
    variant ``slot`` draws, resolved (never ``"latest"``).

    Per axis, the first that applies:

    1. ``slot.frozen`` (a reopened saved plot's version), unless
       ``slot.follow_latest``;
    2. ``slot.variant``; ``"latest"`` on a code axis is the newest version in
       the table (one version project-wide); on a run-options axis, the
       options its function was most recently run under
       (:func:`current_run_level`);
    3. the default: a code or run-options axis takes its latest (user,
       2026-12-09: a re-run with new options is the one meant); a parameter
       axis its first level in declared order (stable, so the same table
       always opens the same way).

    A value naming a level the table does not have is kept as given: the
    figure then shows nothing for the layer and "Not plotted" says why, which
    beats quietly drawing another variant.
    """
    frame = table.frame
    chosen: dict[str, str] = {}
    frozen = {} if slot.follow_latest else dict(slot.frozen)
    for factor in table.variant_factors:
        column = factor.name
        if column not in frame.columns:
            continue
        value: Any = frozen.get(column, slot.variant.get(column))
        if value is None or value == LATEST:
            if is_code_axis(column):
                value = pin_latest(frame, {column: LATEST}, {column: factor.levels})[column]
                if value == LATEST and factor.levels:
                    value = factor.levels[-1]
            elif is_run_axis(column):
                value = current_run_level(table, column)
            elif value == LATEST:
                raise ValueError(
                    f"{column!r} is not a code version, so it has no latest; "
                    f"name one of its values ({_level_text(factor.levels[:5])}…)."
                )
            elif factor.levels:
                value = factor.levels[0]
        if value is not None:
            chosen[column] = _level_text(value)
    unknown = sorted(set(slot.variant) - set(chosen))
    if unknown:
        Log.debug(
            "[layers] %s: variant names %s, not variant axes of this table — ignored",
            slot.variable,
            unknown,
            layer=LAYER,
        )
    return chosen


def current_run_level(table: LongTable, column: str) -> str | None:
    """The run options ``column``'s function was most recently run under:
    the level the source's current records carry.

    scidb owns "current" (``provenance.query.current_run_options``, judged per
    function and output variable over the whole database): a record built
    under options its function has since been re-run away from is never
    flagged latest, at any location. So every record the table's latest flag
    (``LongTable.latest_column``) marks carries the current options, and this
    only reads them. Falls back to the first level, with a warning, when the
    table has no flag or no flagged record names one.
    """
    frame = table.frame
    flag = table.latest_column
    levels = next((f.levels for f in table.variant_factors if f.name == column), [])
    if flag and flag in frame.columns and column in frame.columns:
        current = frame.loc[frame[flag].fillna(False).astype(bool), column].dropna().astype(str)
        counts = current.value_counts()
        if len(counts):
            level = str(counts.index[0])
            if len(counts) > 1:
                Log.warn(
                    "[layers] %s: current records carry %d run-option sets %s; using %r",
                    column, len(counts), counts.to_dict(), level, layer=LAYER,
                )
            Log.debug("[layers] %s: latest run options = %r", column, level, layer=LAYER)
            return level
    fallback = str(levels[0]) if levels else None
    Log.warn(
        "[layers] %s: no current record says which run options are latest; "
        "opening on the first, %r",
        column, fallback, layer=LAYER,
    )
    return fallback


@dataclass
class NarrowedSlot:
    """One slot's rows (:func:`narrow_slot`)."""

    variable: str
    #: The slot's rows: one variant, variant columns and the latest flag dropped.
    frame: pd.DataFrame
    #: The level each variant axis took (:func:`slot_selection`).
    selection: dict[str, str] = field(default_factory=dict)
    #: Schema locations holding this variable but not at :attr:`selection`.
    not_run: pd.DataFrame | None = None
    #: Why, in a sentence per axis that dropped any ("bandpass v3: 2 locations
    #: were never run at it"), for "Not plotted".
    notes: list[str] = field(default_factory=list)


def narrow_slot(table: LongTable, slot: Slot) -> NarrowedSlot:
    """The rows of ``table`` (one variable's) that ``slot`` draws.

    Logs ``[layers] latest <fn> = vN, M locations not run at it`` for every
    code axis that resolved to latest and left locations out, and a WARN
    when the combination was never run anywhere.
    """
    frame = table.frame
    selection = slot_selection(table, slot)
    mask = selection_mask(frame, selection)
    kept = frame[mask]
    keys = [key for key in table.schema_levels if key in frame.columns]
    notes: list[str] = []
    not_run = None
    if keys:
        everywhere = frame[keys].astype(str).drop_duplicates()
        here = kept[keys].astype(str).drop_duplicates()
        missing = everywhere.merge(here, on=keys, how="left", indicator=True)
        not_run = missing[missing["_merge"] == "left_only"][keys].reset_index(drop=True)
        if len(not_run):
            for column, level in selection.items():
                at_level = frame[column].astype(str) == level
                lacking = everywhere.merge(
                    frame[at_level][keys].astype(str).drop_duplicates(),
                    on=keys,
                    how="left",
                    indicator=True,
                )
                count = int((lacking["_merge"] == "left_only").sum())
                if not count:
                    continue
                what = (
                    f"{function_of_axis(column)} {level}"
                    if is_function_axis(column)
                    else f"{column.rsplit('.', 1)[-1]}={level}"
                )
                notes.append(f"{what}: {count} location(s) were never run at it")
                if is_code_axis(column) and slot.variant.get(column, LATEST) == LATEST:
                    Log.info(
                        "[layers] latest %s = %s, %d location(s) not run at it",
                        function_of_axis(column),
                        level,
                        count,
                        layer=LAYER,
                    )
    if len(frame) and not len(kept):
        notes.append(
            f"{slot.variable} was never run at {short_label(selection) or 'this variant'} "
            f"anywhere in the project."
        )
        Log.warn(
            "[layers] %s: no record at %s anywhere — the layer draws nothing",
            slot.variable,
            selection,
            layer=LAYER,
        )
    drop = [factor.name for factor in table.variant_factors if factor.name in kept.columns]
    if table.latest_column and table.latest_column in kept.columns:
        drop.append(table.latest_column)
    Log.debug(
        "[layers] narrowed %s to %s: %d of %d row(s)",
        slot.variable,
        selection,
        len(kept),
        len(frame),
        layer=LAYER,
    )
    return NarrowedSlot(
        variable=slot.variable,
        frame=kept.drop(columns=drop),
        selection=selection,
        not_run=not_run,
        notes=notes,
    )


def narrowed_table(table: LongTable, slot: Slot) -> LongTable:
    """``table`` (one variable's) narrowed to ``slot``'s variant
    (:func:`narrow_slot`), still that variable's own table: the variant
    factors and the latest flag leave. For a path that keeps each variable
    on its own table (a custom ``plot_`` type's data parameters) rather than
    stacking layers."""
    from dataclasses import replace as _replace

    narrowed = narrow_slot(table, slot)
    return _replace(
        table,
        frame=narrowed.frame,
        factors=[f for f in table.factors if not f.is_variant],
        latest_column=None,
        default_pin=None,
        layer_notes={slot.variable: narrowed.notes} if narrowed.notes else {},
    )


def short_label(selection: dict[str, Any]) -> str:
    """A variant as the few words a layer name uses: ``bandpass v2 ·
    low_hz=20``. Code and run axes read ``<function> <level>``; a parameter
    reads ``<param>=<level>`` without its function's namespace (obvious in
    context; the parameter never is). Empty for an empty selection."""
    parts: list[str] = []
    for column, value in selection.items():
        text = _level_text(value)
        if is_function_axis(column):
            parts.append(f"{function_of_axis(column)} {text}")
        else:
            parts.append(f"{column.rsplit('.', 1)[-1]}={text}")
    return " · ".join(parts)


def recorded_combinations(table: LongTable) -> list[dict[str, str]]:
    """Every variant combination ``table`` has records at: the distinct
    ``{variant column: level}`` rows, levels as text (as :func:`slot_selection`
    gives them). Empty for a table with no variant axes.

    The one owner of "does this variant exist"; the ⋔ picker greys a level
    that, with the slot's other choices, matches none of these (user,
    2026-12-09: instead of the old "adopt a combination" buttons)."""
    columns = [f.name for f in table.variant_factors if f.name in table.frame.columns]
    if not columns:
        return []
    distinct = table.frame[columns].drop_duplicates()
    out = [
        {column: _level_text(value) for column, value in zip(columns, row) if not _missing(value)}
        for row in distinct.itertuples(index=False, name=None)
    ]
    Log.debug(
        "[layers] %s: %d recorded variant combination(s) over %s",
        table.name, len(out), columns, layer=LAYER,
    )
    return out


def _missing(value: Any) -> bool:
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def distinguishing_label(table: LongTable, slot: Slot, others: "list[Slot]") -> str:
    """The few words telling ``slot``'s variant apart from ``others`` (slots
    drawing the same variable, from ``table``): :func:`short_label` of only
    the axes where ``slot`` resolves (:func:`slot_selection`) to a level some
    other slot does not. Empty when nothing differs or there are no others.

    The one owner of a duplicate layer's default name suffix
    ("FilteredEMG · low_hz=50", user 2026-12-09); the GUI only composes it
    into a name (``layers.ts uniqueLayerName``)."""
    if not others:
        return ""
    mine = slot_selection(table, slot)
    theirs = [slot_selection(table, other) for other in others]
    differing = {
        axis: level
        for axis, level in mine.items()
        if any(their.get(axis) != level for their in theirs)
    }
    label = short_label(differing)
    Log.debug(
        "[layers] %s %s vs %d other layer(s): differs on %s -> %r",
        slot.variable, mine, len(others), sorted(differing), label, layer=LAYER,
    )
    return label


def _level_text(value: Any) -> str:
    if isinstance(value, (list, tuple, set, frozenset)):
        return "+".join(str(v) for v in value)
    return str(value)
