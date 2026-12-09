"""
Named variants: turning a list of selections into a factor you can plot by.

A :class:`~scistackplot.model.spec.VariantSet` names a region of variant space —
"baseline" is ``Code:bandpass == v1``, "new filter" is ``low_hz in (20, 50)``.
:func:`apply_variant_sets` collapses however many of those a spec carries into
**one ordinary factor**, ``Variant``, whose levels are the names. From that
point on nothing downstream needs to know variants exist: the factor takes a
role, gets a colour or a facet row, and appears in a legend, exactly like
``session``.

Two decisions here are load-bearing.

**Answered columns leave the factor list.** Once "baseline" *means*
``Code:bandpass == v1``, keeping ``Code:bandpass`` as its own factor states the
same thing twice — and worse, with two sets it is a two-level variant factor
nobody assigned, so ``roles.validate`` would refuse the figure the user just
asked for. The information is not lost; it moved into the name. Which columns
count as answered is :func:`_answered`, and both of its rules matter.

**"latest" resolves against the data, never to a hard-coded ordinal.** See
:func:`resolve_selection` — this is the difference between a figure that keeps
every subject and one that silently drops the subjects nobody re-ran.

See ``docs/claude/variant-selection.md`` and ``.claude/plan-plot-variant-rows.md``.
"""

from __future__ import annotations

import re
from dataclasses import replace
from typing import Any

import pandas as pd
from scistacklog import Log

from ..model.spec import PlotSpec, VariantSet
from ..model.table import CODE_FACTOR_PREFIX, RUN_FACTOR_PREFIX, FactorInfo, LongTable

LAYER = "scistackplot"

#: Column (and factor) the named variants collapse into. Named for what it is
#: to a reader of the figure — the legend says "Variant: baseline", not
#: "Code:bandpass: v1", which is the whole point of letting the user name it.
VARIANT_FACTOR = "Variant"

#: Bookkeeping column naming which variable each stacked row came from.
#:
#: Present only when a spec's rows span more than one variable, and never a
#: user-facing factor: it is consumed by :func:`apply_variant_sets` exactly like
#: an answered code axis, because "which variable" is already what the row's
#: name says. Its whole job is to let a row's mask claim only its own
#: variable's rows.
VARIABLE_COLUMN = "Variable"

#: A selection value asking for "whatever is current", rather than a named
#: ordinal. Matches ``scidb.model.variant.LATEST_VERSION``; duplicated as a literal
#: rather than imported because this package must work with no scidb installed.
LATEST = "latest"

_ORDINAL = re.compile(r"^v(\d+)$")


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
    each rule. Rules that genuinely concern *ordinals* (``vN``) stay code-only.
    """
    return is_code_axis(column) or is_run_axis(column)


def function_of_axis(column: str) -> str:
    """The function a code/run axis column names (the column itself otherwise)."""
    for prefix in (CODE_FACTOR_PREFIX, RUN_FACTOR_PREFIX):
        if column.startswith(prefix):
            return column[len(prefix):]
    return column


def resolve_selection(
    frame: pd.DataFrame,
    selection: dict[str, Any],
    *,
    latest_column: str | None = None,
) -> dict[str, Any]:
    """
    Replace every ``"latest"`` in ``selection`` with something the frame can test.

    Two resolutions, and which one applies depends on the rest of the set:

    * **Nothing else pinned** — every code axis in the selection says ``latest``.
      The set filters on ``latest_column``, the per-schema-location flag, and the
      code axes drop out of the selection entirely. This is the important case
      and the reason ``latest`` is not simply "the highest ordinal": a subject
      never re-run under the newest code keeps contributing its own newest
      record instead of vanishing from the figure.
    * **Something else is pinned** to a named ordinal. The location-wise flag is
      no longer usable — a record pinned to ``v1`` is by definition not the
      latest — so the remaining ``latest`` axes resolve to the **highest ordinal
      present in the data**. That does drop locations which never ran it, but
      the user already asked for that by naming a version; the honest thing is
      to say which ordinal it became (the GUI shows ``latest (v3)``), not to
      quietly switch semantics.

    Keys naming a column the frame does not have are dropped, not treated as
    matching nothing: a spec outlives the table it was written against, and a
    stale key must never silently empty a figure.
    """
    present = {k: v for k, v in selection.items() if k in frame.columns}
    dropped = [k for k in selection if k not in frame.columns]
    if dropped:
        Log.debug(
            "variant selection ignores %s — not column(s) of this table",
            dropped,
            layer=LAYER,
        )

    latest_axes = [k for k, v in present.items() if _is_latest(v)]
    if not latest_axes:
        return present

    pinned_elsewhere = any(k not in latest_axes for k in present)
    resolved = {k: v for k, v in present.items() if k not in latest_axes}

    if not pinned_elsewhere and latest_column and latest_column in frame.columns:
        resolved[latest_column] = True
        return resolved

    for axis in latest_axes:
        highest = _highest_ordinal(frame[axis])
        if highest is not None:
            resolved[axis] = highest
    return resolved


def _is_latest(value: Any) -> bool:
    return isinstance(value, str) and value == LATEST


def _highest_ordinal(column: pd.Series) -> Any:
    """The largest ``vN`` in a code column, or None when it holds none.

    Sorted numerically on the ordinal rather than lexically, so ``v10`` beats
    ``v9``. Non-ordinal levels (scidb's ``(n/a)`` for a record whose chain never
    ran this function) are ignored rather than compared against.
    """
    ordinals = []
    for value in column.dropna().astype(str).unique():
        match = _ORDINAL.match(value)
        if match:
            ordinals.append((int(match.group(1)), value))
    if not ordinals:
        return None
    return max(ordinals)[1]


def default_selection(table: LongTable) -> dict[str, Any]:
    """The selection a figure opens on: **exactly one variant**.

    Plotting one thing is the common case; comparing is what you opt into by
    adding a row. Opening on several series is how a figure that nobody asked
    for gets drawn — and worse, how two pipeline variants get read as replicates
    of one condition.

    The rule is deterministic and per axis, so the same table always opens the
    same way:

    * **code axes** -> the latest function body;
    * **branch-param axes** -> the first level, in the table's own declared level
      order (``source._ordered``: natural sort, so ``Parameter1`` opens on ``1``
      and zero-padded IDs go ``01, 02, ... 10`` rather than ``1, 10, 2``).

    Which value a parameter opens on genuinely does not matter — the user
    changes it if they want another — but *stability* does, so it is the level
    order rather than whatever order the rows arrived in.

    **The pin is applied blindly.** Real data is ragged, so (latest code) x
    (first value) may be a combination nobody ever ran, and this will happily
    select nothing. That is deliberate: a rule that quietly picks a different
    value to avoid an empty figure is no longer a rule anyone can predict. The
    empty figure explains itself instead (``capability.variant_summary`` reports
    ``row_count == 0`` and what combinations do exist).

    **Why the latest FLAG and not** ``Code:<fn> = "latest"``. Both spell "latest"
    but they resolve differently, and only one of them is right here.
    :func:`resolve_selection` treats a selection as "nothing else pinned" only
    when every key in it is a ``"latest"`` axis (``pinned_elsewhere``, line ~116)
    — so the moment a branch param is pinned alongside, a ``"latest"`` code axis
    stops resolving through the per-location flag and becomes the **global
    highest ordinal**. That would silently drop every schema location never
    re-run under the newest code. Pinning the boolean flag keeps the
    per-location meaning no matter what else is in the selection, which is the
    behaviour ``test_pin_keeps_locations_never_rerun_under_the_newest_code``
    exists to protect.

    The ordinal fallback below therefore only runs for a source that has code
    axes but no flag to go with them — impossible from scidb, which writes the
    two together, but a CSV or a hand-built table may declare variant factors
    without one.
    """
    # The source's own recommendation comes first and is never overwritten:
    # ``default_pin`` is where a source says which rows are CURRENT, and only
    # scidb can know that. This function's job is to finish the job — pin the
    # axes the source had no opinion about — not to second-guess it.
    #
    # One caveat for a source that pins a code axis to the string ``"latest"``
    # rather than to the flag: adding a branch-param pin beside it flips it to
    # the global highest ordinal (see above). Left alone rather than rewritten,
    # because silently changing what a source asked for is worse than honouring
    # a request it can express and `resolve_selection` documents.
    selection: dict[str, Any] = dict(table.default_pin or {})
    frame = table.frame
    latest = table.latest_column if table.latest_column in frame.columns else None
    if latest:
        selection.setdefault(latest, True)

    for factor in table.variant_factors:
        if factor.name in selection or factor.name not in frame.columns:
            continue
        if is_function_axis(factor.name):
            if latest:
                continue  # already answered, per-location, by the flag
            if is_run_axis(factor.name):
                # No ordinal to prefer: run-option labels have no version order.
                # First level for stability, same as a branch param.
                if factor.levels:
                    selection[factor.name] = _level_text(factor.levels[0])
                continue
            highest = _highest_ordinal(frame[factor.name])
            if highest is not None:
                selection[factor.name] = highest
            elif factor.levels:
                selection[factor.name] = _level_text(factor.levels[-1])
            continue
        if factor.levels:
            selection[factor.name] = _level_text(factor.levels[0])

    Log.debug(
        "default selection for %r: %s", table.name, selection, layer=LAYER
    )
    return selection


def variant_set_mask(
    frame: pd.DataFrame,
    selection: dict[str, Any],
    *,
    latest_column: str | None = None,
) -> pd.Series:
    """Rows this selection keeps — the single definition of what a variant selects.

    Public because the GUI reports *"4 of 24 combinations"* and a per-row count
    per variant, and both have to be measured with exactly the rule the renderer
    will apply. A second implementation that counted differently would put a
    number on screen the figure disagrees with, which is worse than no number.

    A list/tuple/set value means "any of these" — the subcube rule the popup's
    checkboxes produce, and the same membership semantics
    ``scidb.store.database._match_branch_param`` already gives a list-valued
    ``Variant(...)`` kwarg.
    """
    mask = pd.Series(True, index=frame.index)
    resolved = resolve_selection(frame, selection, latest_column=latest_column)
    for key, value in resolved.items():
        column = frame[key]
        if isinstance(value, bool):
            # The latest flag is a real bool column; comparing it as text would
            # depend on how pandas spells True.
            mask &= column.fillna(False).astype(bool) == value
            continue
        as_text = column.astype(str)
        if isinstance(value, (list, tuple, set, frozenset)):
            mask &= as_text.isin({str(v) for v in value})
        else:
            mask &= as_text == str(value)
    return mask


#: Where a row's effective selection came from — the third field of every
#: ``log_effective_selections`` entry, so a log reader can tell "the user said
#: this" from "nothing was said, so the source's current records".
SOURCE_STATED = "stated"
SOURCE_DEFAULT = "source default"
SOURCE_FROZEN = "frozen"


def _names_function_choice(selection: dict[str, Any], latest_column: str | None) -> bool:
    """Whether a selection already says which CODE to draw: a code/run axis,
    or the source's latest flag."""
    return any(
        is_function_axis(key) or (latest_column is not None and key == latest_column)
        for key in selection
    )


def active_frozen(variant: VariantSet, table: LongTable) -> dict[str, list[str]]:
    """The row's frozen columns that this table can apply.

    ``follow_latest`` wins over a freeze: the user asked for current code.
    A frozen column the frame does not carry (the function is back to one
    version, so there is no axis) is ignored — there is nothing to choose
    between, and ``scistackplotdb.saved`` only writes columns that exist.
    """
    if variant.follow_latest or not variant.frozen:
        return {}
    columns = table.frame.columns
    return {
        column: list(levels)
        for column, levels in variant.frozen.items()
        if column in columns and levels
    }


def effective_selection_with_source(
    variant: VariantSet, table: LongTable
) -> tuple[dict[str, Any], str]:
    """``(selection, source)`` — what this row's selection really is.

    The single answer to "which code does a row draw?", consumed by
    :func:`row_mask` (and so by the figure AND the row counts/banner),
    :func:`_answered`, and the no-rows path. Until 2026-10-15 an empty row 0
    meant "the source default" to the figure and "everything" to the banner,
    which reported pooling the figure never did. See
    ``docs/claude/variant-row-selection.md``.

    * **frozen** — a reopened saved plot's code versions. The frozen columns
      and the latest flag leave the selection (``frozen_mask`` answers them;
      "current" AND "v1" would select nothing).
    * **stated** — the selection already names a code/run axis or the latest
      flag, or the source has no default: used as written. Pooling versions
      is reachable only this way, by naming them.
    * **source default** — the selection says nothing about code, so the
      source's ``default_pin`` (the per-location latest flag) is added. A row
      that only says ``low_hz=20``, or nothing at all, draws current code —
      never every version at once.
    """
    return _effective(
        variant.selection,
        active_frozen(variant, table),
        latest_column=table.latest_column,
        default_pin=table.default_pin,
    )


def _effective(
    raw: dict[str, Any],
    frozen: dict[str, list[str]],
    *,
    latest_column: str | None,
    default_pin: dict[str, Any] | None,
) -> tuple[dict[str, Any], str]:
    """The rule itself, with the table's facts passed in — shared by the
    table-bound reader above and by :func:`export_selection`, which has no
    table, so the preview and the exported code cannot apply two rules."""
    selection = dict(raw)
    if frozen:
        for column in frozen:
            selection.pop(column, None)
        if latest_column:
            selection.pop(latest_column, None)
        return selection, SOURCE_FROZEN
    pin = dict(default_pin or {})
    if not pin or _names_function_choice(selection, latest_column):
        return selection, SOURCE_STATED
    return {**pin, **selection}, SOURCE_DEFAULT


def export_selection(
    variant: VariantSet,
    *,
    latest_column: str | None,
    default_pin: dict[str, Any] | None,
) -> dict[str, Any]:
    """The selection exported code loads one row through — what the preview
    applies, spelled for a ``Variant(...)`` wrapper.

    ``latest_column`` and ``default_pin`` are the TABLE's (the same facts
    :func:`effective_selection_with_source` reads), so the export adds the
    latest flag exactly when the preview does. A table with no default — a
    single-generation variable, a CSV — exports the row as written, as the preview draws it. A freeze comes back as the frozen
    ordinal(s) on their ``Code:`` columns.

    Known limit: a freeze of SEVERAL ordinals is "per location, the highest of
    these" in the preview (:func:`frozen_mask`); a ``Variant`` list is "any
    of". The WARN below says so in the log whenever that happens.
    """
    frozen = (
        {}
        if variant.follow_latest
        else {column: list(levels) for column, levels in variant.frozen.items() if levels}
    )
    selection, _source = _effective(
        variant.selection,
        frozen,
        latest_column=latest_column,
        default_pin=default_pin,
    )
    for column, levels in frozen.items():
        selection[column] = levels[0] if len(levels) == 1 else list(levels)
        if len(levels) > 1:
            Log.warn(
                "export: %s is frozen to %s — the preview keeps the highest of "
                "these per schema location, the exported Variant(...) keeps any "
                "of them; re-save the plot on one version for an exact export",
                column,
                levels,
                layer=LAYER,
            )
    return selection


def effective_selection(variant: VariantSet, table: LongTable) -> dict[str, Any]:
    """The selection half of :func:`effective_selection_with_source`."""
    return effective_selection_with_source(variant, table)[0]


def _ordinal_rank(value: str) -> int:
    match = _ORDINAL.match(value)
    return int(match.group(1)) if match else 0


def frozen_mask(
    frame: pd.DataFrame,
    frozen: dict[str, list[str]],
    table: LongTable,
    *,
    within: pd.Series | None = None,
) -> pd.Series:
    """Rows a freeze keeps: per frozen column, only the frozen ordinals, and
    within each schema location only the HIGHEST of them present.

    That is "latest as of the save" reproduced from ordinals alone: a save
    made while subject 01 was on v2 and subject 02 still on v1 froze
    ``[v1, v2]``; reopened after a v3 run, 01 draws v2 and 02 draws v1 — not
    both at 01, which a plain "any of" would pool.

    ``within`` restricts which rows compete (the row's selection and variable
    have already narrowed them), so the per-location best is picked among
    rows the row could draw at all. Locations are the table's schema levels
    plus the stacked ``Variable`` column, so two variables never compete.
    """
    within = within if within is not None else pd.Series(True, index=frame.index)
    mask = pd.Series(True, index=frame.index)
    keys = [key for key in table.schema_levels if key in frame.columns]
    if VARIABLE_COLUMN in frame.columns:
        keys.append(VARIABLE_COLUMN)
    for column, ordinals in frozen.items():
        if column not in frame.columns:
            continue
        values = frame[column].astype(str)
        allowed = values.isin({str(level) for level in ordinals})
        rank = values.map(_ordinal_rank).where(allowed & within & mask, -1)
        if keys:
            best = rank.groupby(
                [frame[key].astype(str) for key in keys], sort=False
            ).transform("max")
        else:
            best = pd.Series(rank.max(), index=frame.index)
        mask &= allowed & (rank == best)
    return mask


def row_mask(
    table: LongTable,
    spec: PlotSpec,
    variant: VariantSet,
) -> pd.Series:
    """Rows one variant ROW claims: its effective selection, its freeze, within
    its own variable.

    The single definition, called by :func:`apply_variant_sets` (which builds
    the figure) and by ``capability.variant_summary`` (which reports how many
    rows each variant matched, and whether it spans versions). Those two
    disagreeing put a "mixes v1 | v2" banner above a figure drawing v2 only
    (2026-10-15) — the same reason :func:`variant_set_mask` is public.
    """
    frame = table.frame
    mask = variant_set_mask(
        frame, effective_selection(variant, table), latest_column=table.latest_column
    )
    if VARIABLE_COLUMN in frame.columns:
        # A row claims only its own variable's rows. Without this, a row
        # pinning `Code:filterEMG=v1` names nothing about a second variable —
        # `resolve_selection` drops keys the frame lacks, deliberately — so it
        # would match every row of that variable too and draw it once per
        # variant, identically.
        mask &= frame[VARIABLE_COLUMN].astype(str) == (
            variant.variable or spec.y_measure
        )
    frozen = active_frozen(variant, table)
    if frozen:
        mask &= frozen_mask(frame, frozen, table, within=mask)
    return mask


def auto_label(
    selection: dict[str, Any],
    *,
    index: int = 0,
    variable: str | None = None,
    latest_column: str | None = None,
    frozen: dict[str, list[str]] | None = None,
) -> str:
    """The name a variant gets until the user types over it.

    **The variable comes first, and the selection qualifies it** —
    ``RawEMG · low_hz=20``. A row's subject is the variable it draws; the
    selection only narrows it. Naming rows by their selection alone was how two
    rows reading "current" and "latest" ended up saying nothing about which was
    EMG and which was force (observed 2026-09-11, scistack.log 12:26:18).

    ``variable`` is the row's own, or the primary measure when it names none.
    Callers pass it; this function never guesses.

    ``latest_column`` spells the source's "these are the current results" flag
    as **current**. It is a boolean flag rather than a coordinate, and
    ``CodeIsLatest=True`` in a legend tells a reader nothing.

    An empty selection with no variable is ``(not set)``, not "all variants":
    an unfilled row is inert (:func:`defined_sets`), so a label promising every
    variant would describe a row that contributes nothing.

    ``frozen`` (a reopened saved plot's versions) is spelled ``load_cbrace v1
    (saved)``, and replaces the latest flag and the frozen columns' own
    selection keys, exactly as :func:`effective_selection_with_source` does —
    "current · load_cbrace v1" would describe something the row does not draw.
    """
    parts: list[str] = []
    frozen = {column: levels for column, levels in (frozen or {}).items() if levels}
    for column, value in selection.items():
        if frozen and (column in frozen or (latest_column and column == latest_column)):
            continue
        text = _level_text(value)
        if latest_column and column == latest_column:
            # A False flag is "not the current code", which is a real thing to
            # ask for and must not read as its opposite.
            parts.append("current" if value is True else f"not {latest_column}")
        elif is_function_axis(column):
            parts.append(f"{function_of_axis(column)} {text}")
        else:
            # Branch params arrive namespaced (``bandpass.low_hz``); the
            # function is usually obvious from context in a legend, the
            # parameter never is.
            parts.append(f"{column.rsplit('.', 1)[-1]}={text}")
    for column, levels in frozen.items():
        parts.append(f"{function_of_axis(column)} {_level_text(levels)} (saved)")

    if variable:
        return f"{variable} · {' · '.join(parts)}" if parts else variable
    if not parts:
        return "(not set)" if index == 0 else f"(not set {index + 1})"
    return " · ".join(parts)


def _level_text(value: Any) -> str:
    if isinstance(value, (list, tuple, set, frozenset)):
        return "+".join(str(v) for v in value)
    return str(value)


def label_variable(
    variant_set: VariantSet, index: int, primary: str | None
) -> str | None:
    """The variable a row is LABELLED by, or None when it is unfilled.

    Three cases, and the third is why this is a function rather than
    ``variant.variable or primary``:

    * the row names its own variable -> that one;
    * the row says something (a selection), or it is **row 0** -> the primary
      measure, because that is what it plots;
    * otherwise -> None, and the row labels itself ``(not set)``.

    Row 0 is special because it always exists: ``roles.default_spec`` seeds it
    for every table, and an empty row 0 means "the primary measure, unnarrowed"
    — a complete statement about the figure, not a blank the user forgot to
    fill in. A row the user ADDED and left empty is the blank, and has to keep
    saying so.
    """
    if variant_set.variable:
        return variant_set.variable
    if variant_set.selection or variant_set.frozen or index == 0:
        return primary
    return None


def says_something(variant_set: VariantSet) -> bool:
    """A selection, a variable, or a frozen pin — any of them is a statement
    about the data. A freeze especially: a reopened saved plot's empty row 0
    with ``frozen={"Code:f": ["v1"]}`` must not fall back to "current"."""
    return bool(variant_set.selection or variant_set.variable or variant_set.frozen)


def is_stated(variant_set: VariantSet, index: int) -> bool:
    """Whether this row says anything — what the panel's "not set" tag reads.

    Row 0 always does (see :func:`label_variable`). Beyond it, a row has to
    name a variable or select something; clicking "+" is not a statement.

    Distinct from :func:`defined_sets`, which decides what the FIGURE does: an
    empty row 0 states "the primary measure" and needs no ``Variant`` factor to
    express, so it is stated but not a defined set.
    """
    return index == 0 or says_something(variant_set)


def set_name(
    variant_set: VariantSet,
    index: int,
    *,
    primary: str | None = None,
    latest_column: str | None = None,
) -> str:
    """What this row is CALLED — in the legend, and in the name box.

    One definition for both, deliberately: a box showing "FilteredEMG" beside a
    legend reading "current" would be two answers to the same question.
    """
    if variant_set.name:
        return variant_set.name
    return auto_label(
        variant_set.selection,
        index=index,
        variable=label_variable(variant_set, index, primary),
        latest_column=latest_column,
        frozen=None if variant_set.follow_latest else variant_set.frozen,
    )


def defined_sets(sets: list[VariantSet]) -> list[VariantSet]:
    """The variants the figure folds into a ``Variant`` factor.

    A row the user has added but not filled in is **inert**: it claims no data,
    contributes no level, and decides nothing about which columns the Variants
    section answers. Treating it as "all variants" instead — which is what an
    empty selection means once applied — made adding a row change the figure
    before the user had said anything about it, and un-answered the code axis
    for every *other* row, dropping `Code:<fn>` back into Factors with a
    pooling error attached.

    Clicking "+" is not a statement about the data. Nothing should happen until
    the row says something.

    Naming a **variable** is saying something, even with no selection: "also
    plot FilteredEMG, all of it" is a complete instruction, and the row it
    describes is a series the figure has to draw.

    **Row 0 folds alongside the others once ANY row is concrete**, even while
    it selects nothing itself. It is seeded for every table
    (``roles.default_spec``) and means "the primary measure, unnarrowed" — so
    leaving it out would make adding a second row *replace* the figure with
    that row alone instead of drawing both. The GUI used to paper over this by
    quietly filling in row 0's variable when the user clicked "+", which put a
    rule about what a figure draws in TypeScript; this is that rule, in the one
    place that decides it.

    With no concrete row anywhere there is nothing to fold: one unnarrowed
    series needs no ``Variant`` factor to express.
    """
    if not any(says_something(variant) for variant in sets):
        return []
    return [
        variant for index, variant in enumerate(sets) if is_stated(variant, index)
    ]


def _answered(table: LongTable, sets: list[VariantSet]) -> set[str]:
    """Columns the named variants have already accounted for.

    These leave the factor list: once "baseline" *means* ``Code:bandpass == v1``,
    keeping the column as its own factor states the same thing twice, and with
    two variants it is an unassigned two-level variant factor that
    ``roles.validate`` refuses — rejecting the very comparison the user asked
    for.

    Two rules, and they differ by axis kind on purpose.

    **Code axes — and run-option axes, which are function axes too — belong to
    the Variants section, entirely.** Once any variant is defined, every
    ``Code:<fn>`` and ``Run:<fn>`` column is answered — whether that variant named
    a version, asked for ``latest``, or selected on the chain-wide
    ``CodeIsLatest`` flag. "Which version of the code" is the question the
    variant rows exist to answer, so offering the same question again as a
    factor is asking the user to decide the same thing twice, in two places,
    with no way to tell which one wins.

    That deliberately allows a variant to hold rows built by different ordinals.
    Usually that is exactly right — under ``latest``, subject A on v2 and
    subject B on v1 are each the newest AT THEIR OWN LOCATION, which is what
    "current" means. Where it is *not* obviously right, the row says so rather
    than the column coming back: see :func:`spanned_code_axes`.

    **Branch-param axes are answered only when EVERY variant answers them** — an
    intersection, not a union. Nothing about "current code" decides which filter
    cutoff to plot, so if one variant pins ``low_hz == 20`` while another leaves
    it open, the second still holds both cutoffs and the user must still say
    what to do with them.
    """
    sets = defined_sets(sets)
    if not sets:
        return set()
    frame = table.frame
    answered = {column for column in frame.columns if is_function_axis(column)}
    if VARIABLE_COLUMN in frame.columns and (
        # ONE variable overall: the column is constant, so offering it as a
        # factor with a single level is noise.
        frame[VARIABLE_COLUMN].nunique(dropna=False) < 2
        # ONE ROW PER VARIABLE: `Variant`'s levels already ARE the variables,
        # so keeping `Variable` too would encode the same distinction twice —
        # "FilteredEMG vs RawEMG" arriving as both a colour and a facet. This
        # is the common stacking case and the original reason this column was
        # always answered: which variable a row came from is what its NAME
        # says.
        or len({variant.variable for variant in sets}) == len(sets)
    ):
        answered.add(VARIABLE_COLUMN)
    # Otherwise — several rows sharing a variable, e.g. three variants each of
    # EMG and force — `Variable` STAYS a factor, and that is load-bearing
    # rather than cosmetic. `Variant` folds all six rows into one flat factor,
    # and `_collapse_aggregates` builds its groupby key from the ROLES, so a
    # column with no role is not in it: averaging `Variant` would average EMG
    # together with force. Keeping `Variable` (defaulted to FACET, and refused
    # FREE/AGGREGATE by `roles.validate`) is what makes variants collapse
    # WITHIN a variable and never across.
    per_variant: list[set[str]] = []
    for variant in sets:
        # The EFFECTIVE selection (and the freeze), not the raw one: what a row
        # answers is what it draws, by the same owner `row_mask` uses.
        per_variant.append(
            set(
                resolve_selection(
                    frame,
                    effective_selection(variant, table),
                    latest_column=table.latest_column,
                )
            )
            | set(active_frozen(variant, table))
        )
    return answered | set.intersection(*per_variant)


#: Schema locations named per version before a span report starts saying
#: "and N more". Enough to recognise a pattern ("ah, only subject 01"), few
#: enough to fit in a banner.
SPAN_LOCATION_LIMIT = 6


def spanned_code_axes(
    rows: pd.DataFrame, selection: dict[str, Any], table: LongTable
) -> dict[str, dict]:
    """Code axes this variant left open and that its rows disagree on.

    The honesty mechanism that lets code axes leave the factor list
    unconditionally. A variant whose rows were built by two different versions
    of a function is pooling code versions — and the figure looks exactly like
    one that is not. Rather than resurrecting the column as a factor (asking the
    user to answer in Factors a question they are already answering in
    Variants), the *row* reports it.

    Returns ``{column: {function, versions, locations, schema_levels,
    truncated}}`` — ``versions`` counts rows per version, ``locations`` names
    the schema locations holding each, capped at
    :data:`SPAN_LOCATION_LIMIT`. Empty when nothing is spanned.

    **The latest flag is no longer exempt, and that is a deliberate reversal.**
    This function used to return ``{}`` outright whenever the selection resolved
    through the per-location ``CodeIsLatest`` flag, on the reasoning that
    spanning ordinals is what per-location "latest" *means*, so reporting it
    would cry wolf on the most ordinary state there is. That argument is sound
    about *frequency* and wrong about *consequence*: the state it stays silent
    about is a figure whose points were computed by different versions of the
    same function, which is precisely the thing a reader cannot see and cannot
    afford to assume away. The user's call, 2026-09-11 — if the body actually
    used differs between schema locations, say so prominently.

    So "latest" is now reported like any other unpinned code axis. What makes
    that tolerable rather than noisy is *which locations hold which version*:
    "v1 everywhere except subject 01" is a sentence someone can act on, where a
    bare "pools 2 versions" on the most common state in the system is not.

    Do not restore the exemption without re-reading
    ``docs/claude/plot-variant-rows.md`` §3, which argued for it.
    """
    from ..model.table import natural_sort_key

    resolved = resolve_selection(
        rows, selection, latest_column=table.latest_column
    )
    levels_of = [key for key in table.schema_levels if key in rows.columns]
    spans: dict[str, dict] = {}

    for column in rows.columns:
        if not is_function_axis(column) or column in resolved:
            continue
        present = rows[column].dropna().astype(str)
        if present.nunique() <= 1:
            continue

        versions: dict[str, int] = {}
        locations: dict[str, list[str]] = {}
        truncated = False
        for version in sorted(present.unique(), key=natural_sort_key):
            at_version = rows.loc[present.index[present == version]]
            versions[version] = int(len(at_version))
            if not levels_of:
                # A CSV, or a table with no schema — the versions are still
                # worth reporting, there is just nowhere to place them.
                locations[version] = []
                continue
            labels = sorted(
                {
                    "/".join(str(value) for value in label)
                    for label in at_version[levels_of].itertuples(index=False)
                },
                key=natural_sort_key,
            )
            locations[version] = labels[:SPAN_LOCATION_LIMIT]
            truncated = truncated or len(labels) > SPAN_LOCATION_LIMIT

        spans[column] = {
            "function": function_of_axis(column),
            "versions": versions,
            "locations": locations,
            # What a location string means, outermost first, so a reader knows
            # whether "01/pre/2" is subject/session/trial or something else.
            "schema_levels": levels_of,
            "truncated": truncated,
        }
    return spans


def describe_span(span: dict) -> str:
    """One sentence naming the versions and where each one is.

    Shared so the log warning, the row tag and the figure banner cannot describe
    the same span three different ways — the reason every other count in this
    module goes through one function.
    """
    parts = []
    for version, count in span["versions"].items():
        where = span["locations"].get(version) or []
        if where:
            listed = ", ".join(where)
            if span["truncated"] and len(where) == SPAN_LOCATION_LIMIT:
                listed += ", …"
            parts.append(f"{version} ({listed})")
        else:
            parts.append(f"{version} ({count} row(s))")
    return f"{span['function']}: {'; '.join(parts)}"


def stale_role_names(
    spec: PlotSpec, table: LongTable, derived: LongTable
) -> tuple[list[str], list[str]]:
    """The spec's role names that no longer name a factor, as
    ``(answered, missing)``.

    *answered*: a factor of the raw table that a variant claimed, so it is gone
    from ``derived``. *missing*: a factor of NEITHER table.

    This is the one statement of the rule. :func:`strip_answered_roles` acts on
    it at every resolve, and ``restore.reconcile`` reports it when a saved plot
    is reopened. Two copies of the predicate would disagree about what "stale"
    means.
    """
    answered = [
        name
        for name in spec.roles
        if table.has_factor(name) and not derived.has_factor(name)
    ]
    # A role for a factor NEITHER table has. Until 2026-09-19 this was left
    # for `validate` to refuse as a typo. In the panel that refusal cannot be
    # fixed: the factor is not listed, so its role cannot be removed -- the
    # case being a spec saved against a deeper variable, reopened after the
    # variable moved to a coarser level (the integration suite, plan B9).
    # Dropped with a WARN instead, so the figure draws and the log says what
    # was ignored. `validate` still refuses it for a direct library caller.
    # In NEITHER table: a derived factor (a level group's `Phase`, the
    # `Variant` axis) exists only in `derived`, and must not be mistaken for
    # a missing one.
    # Nor a factor the text-measure rewrite makes later (`categorical`'s
    # `Level`, which the opening assignment of a text measure names): it is
    # in neither table YET, and dropping its role would ungroup the categories.
    from .categorical import synthetic_factor_names

    pending = synthetic_factor_names(spec, derived)
    missing = [
        name
        for name in spec.roles
        if not table.has_factor(name)
        and not derived.has_factor(name)
        and name not in pending
    ]
    return answered, missing


def strip_answered_roles(
    spec: PlotSpec, table: LongTable, derived: LongTable
) -> PlotSpec:
    """Drop roles naming factors the variants answered.

    A role assigned before a variant claimed its column is not a mistake, it is
    stale — and ``validate`` would call it an unknown factor and refuse to draw
    anything. Two ways in, both ordinary:

    * ``default_assignment`` makes a multi-level ``Code:<fn>`` the coloured
      grouping layer, and the table then opens on the "current" variant, which
      answers it;
    * the user assigns a code axis to a facet, then adds a variant that pins it.

    Names that were never a factor of either table are dropped too, with a
    WARN (since 2026-09-19 -- see the comment below): refusing them was an
    unfixable state in the panel.

    The grouping order and the colour go with the role: a stale name left in
    ``groups`` is harmless (``ordered_groups`` ignores non-holders) but a stale
    ``color`` would fail ``validate``'s "colour names a grouping layer" rule
    for a factor the user never un-coloured.
    """
    stale, missing = stale_role_names(spec, table, derived)
    if missing:
        Log.warn(
            "role(s) for %s ignored -- not factors of this table (%s)",
            missing,
            derived.factor_names,
            layer=LAYER,
        )
        stale = [*stale, *missing]
    if not stale:
        return spec
    Log.debug(
        "dropping role(s) %s — the named variants now account for those columns",
        stale,
        layer=LAYER,
    )
    return replace(
        spec,
        roles={k: v for k, v in spec.roles.items() if k not in stale},
        groups=[g for g in spec.groups if g not in stale],
        color=None if spec.color in stale else spec.color,
    )


def _apply_default_pin(table: LongTable) -> LongTable:
    """A figure with NO variant rows draws what the source says is current.

    The source's ``default_pin`` is that answer (scidb's per-location
    ``CodeIsLatest`` flag). Until 2026-10-01 it was read only when the GUI
    built a variant row (:func:`default_variant_selection`), so a figure with
    no rows (the normal case for a variable with one variant) drew EVERY
    generation: ``DemographicsTable`` plotted one subject's newest one-row
    record and its superseded whole-table record together, 17 rows where there
    should be one. An unnamed plot now reads what an unnamed load reads.

    The selection comes from :func:`effective_selection_with_source` for an
    empty row — the SAME owner a stated row goes through, so the figure and
    the row counts/banner (``capability.variant_summary``) cannot disagree
    about what an empty row draws again (2026-10-15).

    The function axes the pin answered **leave the factor list**, as they do
    for any defined row (:func:`_answered`). Left in, a ``Code:fn`` column
    whose rows were already filtered to one version got no role, defaulted to
    ITERATE, and titled the figure ``Code:fn=v2``.

    No pin (one generation, a CSV source) leaves the table untouched, so a
    project with nothing superseded behaves exactly as before.
    """
    pin, _source = effective_selection_with_source(VariantSet(), table)
    frame = table.frame
    if not pin:
        Log.info(
            "variant selection: no variant rows and no source default — all %d row(s)",
            len(frame),
            layer=LAYER,
        )
        return table
    mask = variant_set_mask(frame, pin, latest_column=table.latest_column)
    kept = int(mask.sum())
    answered = [
        factor.name for factor in table.factors if is_function_axis(factor.name)
    ]
    Log.info(
        "variant selection: no variant rows — the source default %s keeps %d of "
        "%d row(s)%s; answers %s",
        pin,
        kept,
        len(frame),
        "" if kept == len(frame) else f" ({len(frame) - kept} superseded row(s) dropped)",
        answered or "no function axis",
        layer=LAYER,
    )
    factors = [f for f in table.factors if f.name not in answered]
    if kept == len(frame) and not answered:
        return table
    return replace(table, frame=frame[mask].copy(), factors=factors)


def apply_variant_sets(spec: PlotSpec, table: LongTable) -> LongTable:
    """
    Fold ``spec.variant_sets`` into a ``Variant`` factor on a derived table.

    Returns ``table`` unchanged when the spec names no variants — or none that
    say anything yet (:func:`defined_sets`) — so a project that never edited a
    function or swept a parameter pays nothing and behaves exactly as before,
    and a half-added row changes nothing until it is filled in.

    Rows matching no set are dropped: the sets are the figure's subject, and a
    row belonging to none of them was not asked for. A row matching several
    goes to the **first** — overlapping selections are legal (``all where
    low_hz=20`` and ``all where code=v1`` genuinely intersect) and duplicating
    the row into both would double-count it in every mean.
    """
    sets = defined_sets(spec.variant_sets)
    if not sets:
        return _apply_default_pin(table)

    frame = table.frame
    names = [
        set_name(
            s,
            i,
            primary=spec.y_measure,
            latest_column=table.latest_column,
        )
        for i, s in enumerate(sets)
    ]
    assigned = pd.Series(pd.NA, index=frame.index, dtype="object")
    counts: list[int] = []

    for name, variant in zip(names, sets, strict=True):
        mask = row_mask(table, spec, variant)
        fresh = mask & assigned.isna()
        counts.append(int(fresh.sum()))
        assigned[fresh] = name

        # Code axes leave the factor list unconditionally, so a variant that
        # quietly straddles two versions has to say so here — this is the log
        # half of what the GUI shows on the row.
        spans = spanned_code_axes(
            frame[fresh], effective_selection(variant, table), table
        )
        if spans:
            Log.warn(
                "variant %r was built by MORE THAN ONE version of the code — "
                "%s. The figure cannot show this; pin a version on the row, or "
                "split it into one variant per version.",
                name,
                " | ".join(describe_span(span) for span in spans.values()),
                layer=LAYER,
            )

    kept = frame[assigned.notna()].copy()
    kept[VARIANT_FACTOR] = assigned[assigned.notna()]

    factors = [f for f in table.factors if f.name not in _answered(table, sets)]
    factors.insert(
        0,
        FactorInfo(
            name=VARIANT_FACTOR,
            # Declared order, not the order the data happens to be in: the rows
            # are a list the user arranged, and a legend that reorders itself
            # when a variant loses its last record is disorienting.
            levels=[name for name, count in zip(names, counts, strict=True) if count],
            is_variant=True,
        ),
    )

    empty = [name for name, count in zip(names, counts, strict=True) if not count]
    if empty:
        # Never silent: a variant that matched nothing is either a typo or a
        # pipeline that was never run, and both look identical to "it worked"
        # if the only symptom is a missing series.
        Log.warn(
            "variant(s) %s matched no rows — they contribute nothing to the "
            "figure. Check the selection against what has actually run.",
            empty,
            layer=LAYER,
        )
    Log.info(
        "variant sets kept %d of %d row(s): %s",
        len(kept),
        len(frame),
        dict(zip(names, counts, strict=True)),
        layer=LAYER,
    )
    log_effective_selections(names, sets, counts, table)

    present = [name for name, count in zip(names, counts, strict=True) if count]
    if spec.figure_level is not None and len(present) > 1:
        # Under a plot level each row is a layer with its own panel unless it
        # shares another's (reduce.panel_assignment: the one owner).
        from .panel_assignment import PANEL_FACTOR, panel_labels

        labels = panel_labels(spec, table, names, sets)
        kept[PANEL_FACTOR] = kept[VARIANT_FACTOR].map(labels)
        factors.insert(
            1,
            FactorInfo(
                name=PANEL_FACTOR,
                levels=list(dict.fromkeys(labels[name] for name in present)),
                is_variant=True,
            ),
        )

    return replace(table, frame=kept, factors=factors)


def log_effective_selections(
    names: list[str],
    sets: list[VariantSet],
    counts: list[int],
    table: LongTable,
) -> None:
    """One INFO naming, per row, what it REALLY selected and why.

    ``name: stated|source default|frozen <selection> [frozen <cols>] -> N
    row(s)``. The diagnostic for the 2026-10-15 class of bug: if a banner or
    a count ever disagrees with the figure again, this line shows which
    selection the figure applied, beside whatever the other reader claims.
    """
    parts = []
    for name, variant, count in zip(names, sets, counts, strict=True):
        selection, source = effective_selection_with_source(variant, table)
        frozen = active_frozen(variant, table)
        parts.append(
            f"{name!r}: {source} {selection}"
            + (f" frozen {frozen}" if frozen else "")
            + (" (follow latest)" if variant.follow_latest else "")
            + f" -> {count} row(s)"
        )
    Log.info(
        "variant rows' effective selections: %s",
        "; ".join(parts),
        layer=LAYER,
    )
