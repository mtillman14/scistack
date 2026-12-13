"""
``plot_data(spec, table)`` — the long table a plot is drawn from, as data.

"Save data" in the Plot Studio writes this frame to CSV so that the statistics
run on exactly the rows the figure shows. It is NOT a re-derivation: it takes
the same plan ``resolve`` takes (variants folded, level groups, the 1-D cell
collapse, filters, the ITERATE fan-out) and, per figure, the same
``reduce._sample_frame`` the marks are built from. See
``docs/claude/plot-data-export.md``.

**The default is the sample.** With ``[subject, session, speed, trial,
cycle]``, session grouped, speed separating figures and subject / trial /
cycle collapsed, the chain averages cycle within trial, then trial within
subject; subject is the sample. The CSV is then ``subject, session, speed,
<measure>`` — the rows a bar summarises into mean ± error, a box draws as a
distribution and a scatter draws as points (every kind draws the sample:
schema-level parity, 2026-09-19).

**A depth keeps more.** ``depth="trial"`` cuts the chain before trial
(``roles.chain_cut``, the rule "Show sample" uses): only cycle is averaged,
every trial of every subject is a row. ``depth="cycle"`` — the deepest
collapsed key — averages nothing.

**Struct / table variables** (scalar fields melted into a ``ColName`` field
factor by the source) are written **one column per field** by default —
``subject, session, RTA, RMG, …`` — the layout a repeated-measures package
expects (``fields_as_columns=True``, the user's default, 2026-09-19). It
applies to the field factor ONLY (``FactorInfo.is_field``), and only when the
field survives the chosen depth. ``fields_as_columns=False`` keeps the long
form with a ``ColName`` column.

Scalar measures only (user decision, 2026-09-19). A 1-D measure drawn by a
scalar kind has been reduced to one value per record by the cell collapse, so
it IS scalar here and qualifies; a raw 1-D or 2-D measure is refused with the
reason (:func:`data_unavailable`).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from scistacklog import Log

from ..reduce.compare import plan_comparison, value_column
from ..model.roles import chain_cut, collapse_order, collapse_steps
from ..model.shape import Shape
from ..model.spec import CategoricalStat, LocationFilter, PlotSpec
from ..model.boundary import takes_compiled
from ..model.compiled import export_names
from ..model.table import LongTable
from ..reduce.temporal import TemporalAxis, from_axis_ms, normalize_mode, zone_title

LAYER = "scistackplot"

#: The "Save data" choices that write what a histogram or a regression
#: COMPUTED rather than the rows it was computed from. Not schema keys, so
#: they can never collide with one.
BARS_DEPTH = "__bars"
FITS_DEPTH = "__fits"
#: The "Not plotted" list as CSV (the popup's Save button): every item of
#: every figure's ``omissions.OmissionReport``, never truncated. Offered
#: for every kind (it is not a depth of the sample), so it is not in
#: :func:`data_export_options`.
NOT_PLOTTED_DEPTH = "__not_plotted"


@dataclass(frozen=True)
class DataDepth:
    """One choice in the "Save data" depth picker.

    ``key`` is the deepest schema key kept as its own column (None when
    nothing is collapsed — the rows as plotted); ``averaged`` the collapsed
    keys averaged away first, deepest first; ``columns`` the header the file
    will have, in order.
    """

    key: str | None
    label: str
    averaged: list[str]
    columns: list[str]
    #: The header with one column per FIELD (``fields_as_columns``), or None
    #: when this depth has no field factor to spread (none in the table, or
    #: collapsed away at this depth).
    wide_columns: list[str] | None = None
    #: What the file's header READS: ``columns`` / ``wide_columns`` with each
    #: compared value column named after what it holds
    #: (``compare.value_column``: ``M, % change from session s1``). Equal to
    #: them when nothing is compared. ``columns`` stay the frame's own names,
    #: which ``plot_data`` selects by before it renames.
    header: list[str] = field(default_factory=list)
    wide_header: list[str] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "label": self.label,
            "averaged": list(self.averaged),
            "columns": list(self.columns),
            "wide_columns": list(self.wide_columns) if self.wide_columns is not None else None,
            "header": list(self.header or self.columns),
            "wide_header": (
                list(self.wide_header) if self.wide_header is not None else None
            ),
        }

    def renames(self) -> dict[str, str]:
        """``{frame column: written name}`` for the columns that change."""
        pairs = list(zip(self.columns, self.header or self.columns))
        if self.wide_columns is not None and self.wide_header is not None:
            pairs += list(zip(self.wide_columns, self.wide_header))
        return {old: new for old, new in pairs if old != new}


@dataclass(frozen=True)
class DataExportOptions:
    """What "Save data" can write for a spec — the one statement of it, read
    by :func:`plot_data` (to validate a depth) and by the capability report
    (to draw the button and the picker)."""

    available: bool
    reason: str | None = None
    #: Default first, then progressively deeper.
    depths: list[DataDepth] = field(default_factory=list)
    #: The collapse chain, deepest first, and the sample key(s) — for the
    #: panel's wording and the log.
    chain: list[str] = field(default_factory=list)
    sample: list[str] = field(default_factory=list)
    pooled: bool = False
    #: The struct field factor (``ColName``) that "one column per field"
    #: spreads, when some depth keeps it; None otherwise (no checkbox).
    field_factor: str | None = None

    @property
    def default(self) -> DataDepth | None:
        return self.depths[0] if self.depths else None

    def depth(self, key: str | None) -> DataDepth:
        """The choice for ``key`` (None = the default), or ValueError naming
        the choices."""
        if key is None:
            if self.default is None:
                raise ValueError(self.reason or "Nothing to export.")
            return self.default
        for depth in self.depths:
            if depth.key == key:
                return depth
        raise ValueError(
            f"No export depth {key!r}; choose one of "
            f"{[d.key for d in self.depths]}."
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "available": self.available,
            "reason": self.reason,
            "depths": [d.to_dict() for d in self.depths],
            "default": self.default.key if self.default else None,
            "chain": list(self.chain),
            "sample": list(self.sample),
            "pooled": self.pooled,
            "field_factor": self.field_factor,
        }


def data_unavailable(shape: Shape) -> str | None:
    """Why the drawn measure cannot be exported, or None when it can.

    ``shape`` is the DRAWN shape — after the cell collapse, so a 1-D measure
    drawn as a violin is scalar here."""
    if shape is Shape.SCALAR:
        return None
    if shape is Shape.SERIES_1D:
        return (
            "This plot draws a 1-D measure (a series per record). Saving its "
            "data is supported for scalar plots only — choose a scalar kind "
            "(bar, box, violin, point, strip), which reduces each record to "
            "one value first, and that value is what is saved."
        )
    if shape is Shape.MATRIX_2D:
        return "This plot draws a 2-D measure; saving its data is supported for scalar plots only."
    return f"This plot draws a {shape} measure; saving its data is supported for scalar plots only."


@takes_compiled
def data_export_options(
    spec: PlotSpec,
    roles: dict,
    table: LongTable,
    shape: Shape | None = None,
) -> DataExportOptions:
    """The depths "Save data" offers.

    ``table`` is the table the figure is drawn from — variants folded, level
    groups applied, the cell collapse done (``capabilities`` holds it as
    ``collapsed``, a plan as ``plan.table``) — and ``roles`` the completed
    roles. ``shape`` defaults to the drawn measure's shape in ``table``.

    Pure over those inputs, so the capability report can offer the picker
    without building a plan, and :func:`plot_data` validates a depth with
    the very same answer.
    """
    shape = shape or table.shape_of(spec.y_measure)
    reason = data_unavailable(shape)
    if reason is not None:
        # INFO: this is the panel's only explanation for a greyed-out
        # "Save data (CSV)" button, so the log must be able to answer it too.
        Log.info(
            "[data-export] unavailable for %s (kind=%s, drawn shape=%s): %s",
            spec.display_name() or spec.y_measure,
            spec.kind,
            shape,
            reason,
            layer=LAYER,
        )
        return DataExportOptions(available=False, reason=reason)

    order = collapse_order(roles, table)
    steps = collapse_steps(spec, roles, table)
    present = list(table.frame.columns)
    field_name = _field_factor(table)
    field_levels = _field_levels(spec, table, field_name) if field_name else []

    # Compare to reference: the value columns are NAMED after what they hold
    # (`compare.value_column`), so a saved file cannot pass for raw data.
    comparison = plan_comparison(spec, roles, table)
    suffix = _temporal_suffix(spec, table, comparison) + _categorical_suffix(spec, table)
    names = export_names(spec)

    def depth(key: str | None, averaged: list[str], label: str) -> DataDepth:
        columns = _columns(present, averaged, spec, table)
        wide = (
            _wide_header(columns, field_name, field_levels, spec)
            if field_name in columns
            else None
        )
        return DataDepth(
            key=key,
            label=label,
            averaged=averaged,
            columns=columns,
            wide_columns=wide,
            header=_written(columns, [spec.y_measure], comparison, suffix, names),
            wide_header=(
                _written(
                    wide, _wide_values(wide, columns, field_name, spec), comparison, suffix, names
                )
                if wide is not None
                else None
            ),
        )

    if not order:
        depths = [depth(None, [], "As plotted — nothing is collapsed, one row per mark")]
    elif spec.aggregate.pooled:
        # Pooled: every collapsed key is the sample at once, so the plotted
        # rows already hold every collapsed level unaveraged — there is no
        # deeper choice to offer.
        depths = [
            depth(
                order[-1],
                [],
                f"As plotted — pooled ({' x '.join(reversed(order))}), nothing averaged",
            )
        ]
    else:
        sample = order[-1]
        depths = [
            depth(
                sample,
                list(steps.pre),
                f"{sample} — the plotted sample"
                + (f" ({', '.join(steps.pre)} averaged)" if steps.pre else ""),
            )
        ]
        # Deeper cuts, shallowest first: trial, then cycle.
        for key in reversed(order[:-1]):
            averaged, _kept = chain_cut(order, key)
            label = (
                f"down to {key} (raw — nothing averaged)"
                if not averaged
                else f"down to {key} ({', '.join(averaged)} averaged)"
            )
            depths.append(depth(key, averaged, label))

    # The derived tables of the continuous-x kinds: what the figure computed
    # FROM the sample rows above, one row per bar or per fitted line.
    if str(spec.kind) == "histogram":
        stat = str(spec.histogram.stat)
        bar_columns = ["bin_kind", "bin_start", "bin_end", "count", *([stat] if stat != "count" else [])]
        depths.append(
            DataDepth(
                key=BARS_DEPTH,
                label="The bars — one row per bin (and colour level), as drawn",
                averaged=[],
                columns=bar_columns,
                header=bar_columns,
            )
        )
    elif str(spec.kind) == "regression":
        fit_columns = ["n", "slope", "intercept", "r_squared", "p_value", "reason"]
        depths.append(
            DataDepth(
                key=FITS_DEPTH,
                label="The fitted lines — one row per fit (panel and colour level)",
                averaged=[],
                columns=fit_columns,
                header=fit_columns,
            )
        )

    Log.debug(
        "[data-export] available for %s (kind=%s): %d depth(s) %s",
        spec.value_text,
        spec.kind,
        len(depths),
        [d.key for d in depths],
        layer=LAYER,
    )
    return DataExportOptions(
        available=True,
        depths=depths,
        chain=list(order),
        sample=list(steps.sample),
        pooled=bool(spec.aggregate.pooled),
        field_factor=(
            field_name if any(d.wide_columns is not None for d in depths) else None
        ),
    )


@takes_compiled
def plot_data(
    spec: PlotSpec,
    table: LongTable,
    *,
    depth: str | None = None,
    fields_as_columns: bool = True,
) -> pd.DataFrame:
    """The long table ``spec``'s figures are drawn from — every figure of the
    fan-out in one frame, the figure keys as columns. A plot of several
    reduction groups (``reduce.compose``) writes each group's rows, the
    ``Layer`` column telling them apart (plan-plot-per-layer-reduction,
    Stage 6). ``depth`` is the lead group's; a group that does not offer it
    writes its plotted rows, and the log says so. A group that cannot be
    saved (a 1-D one) is left out with its reason logged; only when no group
    can be saved is the first group's reason raised.
    """
    if not getattr(spec, "overlays", None) or depth == NOT_PLOTTED_DEPTH:
        return _plot_data_group(spec, table, depth=depth, fields_as_columns=fields_as_columns)
    from dataclasses import replace

    from ..reduce.resolve import _overlay_pairs, _plan

    pieces: list[pd.DataFrame] = []
    first_error: ValueError | None = None
    groups = [(replace(spec, overlays=[]), table), *_overlay_pairs(spec, table)]
    for index, (group, group_table) in enumerate(groups):
        if group_table is None:
            Log.warn("[plot-data] group %d %s has no table: not written", index, group.drawn_layer_names, layer=LAYER)
            continue
        try:
            mine = depth
            if depth is not None and index > 0:
                plan = _plan(group, group_table)
                plan_options = data_export_options(plan.spec, plan.roles, plan.table, plan.shape)
                if depth not in [d.key for d in plan_options.depths]:
                    Log.info(
                        "[plot-data] group %d %s has no depth %r: its plotted rows written",
                        index, group.drawn_layer_names, depth, layer=LAYER,
                    )
                    mine = None
            pieces.append(
                _plot_data_group(group, group_table, depth=mine, fields_as_columns=fields_as_columns)
            )
        except ValueError as exc:
            first_error = first_error or exc
            Log.warn("[plot-data] group %d %s not written: %s", index, group.drawn_layer_names, exc, layer=LAYER)
    if not pieces:
        raise first_error or ValueError("No layer of this plot has data to save.")
    frame = pd.concat(pieces, ignore_index=True, sort=False)
    Log.info(
        "[plot-data] %d reduction group(s): %s row(s) -> %d",
        len(pieces), [len(p) for p in pieces], len(frame), layer=LAYER,
    )
    return frame


def _plot_data_group(
    spec: PlotSpec,
    table: LongTable,
    *,
    depth: str | None = None,
    fields_as_columns: bool = True,
) -> pd.DataFrame:
    """:func:`plot_data` of ONE reduction group (the whole plot when there
    is only one).

    ``depth`` is a :class:`DataDepth` key from :func:`data_export_options`;
    None is the default (the plotted sample). Raises :class:`ValueError` (a
    ``RoleError`` for an invalid spec) with the reason when the spec's data
    cannot be exported.

    ``fields_as_columns`` spreads a struct variable's field factor
    (``ColName``) into one column per field — the default, as in the GUI's
    checkbox. It is a pure reshape of the long rows (:func:`_fields_to_columns`):
    no value is averaged, dropped or added, and a field a record lacks is an
    empty cell. Inert when there is no field factor at the chosen depth.

    Rows whose measure is missing are dropped, as the figure drops them
    (``reduce._panel_frame``), and the count is logged: a CSV row the plot
    never drew would break the parity this function exists for.
    """
    from ..reduce.compare import apply as apply_comparison, compare_sample, plan_comparison
    from ..reduce.resolve import _collapse_levels, _plan, _sample_frame
    from ..model.roles import CollapseSteps

    if depth == NOT_PLOTTED_DEPTH:
        return not_plotted_table(spec, table)
    with Log.timer("plot_data", layer=LAYER, extra=str(spec.kind)) as timing:
        with timing.phase("plan"):
            plan = _plan(spec, table)
            options = data_export_options(plan.spec, plan.roles, plan.table, plan.shape)
            if not options.available:
                raise ValueError(options.reason)
            chosen = options.depth(depth)
            steps = collapse_steps(plan.spec, plan.roles, plan.table)
        if chosen.key in (BARS_DEPTH, FITS_DEPTH):
            return _derived_table(spec, table, chosen.key)

        pieces: list[pd.DataFrame] = []
        with timing.phase("collapse", extra=f"{len(plan.groups)} figure(s)"):
            # Compare to reference: the CSV holds the plotted (compared) values,
            # from the same `compare` calls the figure makes (plan D7).
            comparison = plan_comparison(plan.spec, plan.roles, plan.table)
            for figure_key, group in plan.groups:
                as_plotted = list(chosen.averaged) == list(steps.pre)
                if as_plotted or comparison is not None:
                    # The default: the very call the figure makes. (Also the
                    # baseline of a deeper cut when compared.)
                    sample_rows = _sample_frame(group, steps, plan.spec, plan.table, None)
                if as_plotted:
                    rows = sample_rows
                else:
                    rows = _sample_frame(
                        group,
                        CollapseSteps(pre=list(chosen.averaged), sample=[]),
                        plan.spec,
                        plan.table,
                        None,
                    )
                if comparison is not None:
                    compared, base, _outcome = compare_sample(
                        sample_rows, comparison, plan.spec.y_measure, None, what="save data"
                    )
                    rows = (
                        compared
                        if as_plotted
                        else apply_comparison(
                            rows, comparison, base, plan.spec.y_measure, None,
                            what=f"save data, down to {chosen.key}",
                        )[0]
                    )
                Log.debug(
                    "[plot-data] figure %s: %d row(s)",
                    ", ".join(f"{k}={v}" for k, v in figure_key.items()) or "single",
                    len(rows),
                    layer=LAYER,
                )
                pieces.append(rows)

        with timing.phase("assemble"):
            frame = pd.concat(pieces, ignore_index=True) if pieces else plan.frame.iloc[:0]
            columns = [name for name in chosen.columns if name in frame.columns]
            dropped_internal = [c for c in frame.columns if str(c).startswith("__")]
            if dropped_internal:
                Log.debug(
                    "[plot-data] internal column(s) not written: %s",
                    dropped_internal,
                    layer=LAYER,
                )
            frame = frame[columns]
            y = plan.spec.y_measure
            missing = frame[y].isna() | pd.to_numeric(frame[y], errors="coerce").isna()
            if missing.any():
                Log.info(
                    "[plot-data] %d row(s) with no %s dropped — the figure does "
                    "not draw them either",
                    int(missing.sum()),
                    y,
                    layer=LAYER,
                )
                frame = frame[~missing]
            frame = _ordered(frame, plan.table).reset_index(drop=True)
            spread = options.field_factor if fields_as_columns else None
            if spread and spread in frame.columns:
                long_rows = len(frame)
                frame = _fields_to_columns(
                    frame, spread, plan.spec, plan.table,
                    levels=_field_levels(plan.spec, plan.table, spread),
                )
                Log.info(
                    "[plot-data] one column per %s: %d long row(s) -> %d row(s), "
                    "field column(s) %s",
                    spread,
                    long_rows,
                    len(frame),
                    [c for c in frame.columns if c not in chosen.columns],
                    layer=LAYER,
                )
            # A datetime measure is written as the axis shows it: ISO wall-clock
            # text in the plot's time zone mode, the zone said in the header
            # (`_temporal_suffix`). Compared, it is hours and stays a number.
            if plan.temporal is not None and comparison is None and y in frame.columns:
                frame[y] = [
                    "" if v != v else from_axis_ms(v).isoformat()
                    for v in pd.to_numeric(frame[y], errors="coerce")
                ]
                Log.info(
                    "[plot-data] %s written as wall-clock datetimes in %s",
                    y, zone_title(plan.temporal.mode), layer=LAYER,
                )
            # A text measure drawn as its categories: written as the category
            # text, not its axis position (`categorical`, VALUE mode).
            categories = (
                plan.table.measure(y).levels
                if plan.table.measure(y).categorical is CategoricalStat.VALUE
                else None
            )
            if categories and y in frame.columns:
                codes = pd.to_numeric(frame[y], errors="coerce")
                frame[y] = [
                    "" if v != v else str(categories[int(v)]) for v in codes
                ]
                Log.info("[plot-data] %s written as its category text", y, layer=LAYER)
            # A datetime x measure, the same way.
            x = plan.spec.x_measure
            if plan.temporal_x is not None and x and x in frame.columns:
                frame[x] = [
                    "" if v != v else from_axis_ms(v).isoformat()
                    for v in pd.to_numeric(frame[x], errors="coerce")
                ]
                Log.info(
                    "[plot-data] %s written as wall-clock datetimes in %s",
                    x, zone_title(plan.temporal_x.mode), layer=LAYER,
                )
            # Last: every step above reads the frame's own names. A compared
            # value column is written under what it holds (`DataDepth.header`,
            # the header the picker showed).
            renames = chosen.renames()
            if renames:
                frame = frame.rename(columns=renames)
                Log.info("[plot-data] compared value column(s) named %s", renames, layer=LAYER)

    Log.info(
        "[plot-data] %s: %d figure(s), chain %s, values %s, depth=%s%s -> %d row(s) x %d "
        "column(s) %s",
        plan.spec.value_text,
        len(plan.groups),
        _describe_chain(options),
        comparison.describe() if comparison is not None else "raw",
        chosen.key or "as plotted",
        ", one column per field" if fields_as_columns and chosen.wide_columns else "",
        len(frame),
        len(frame.columns),
        list(frame.columns),
        layer=LAYER,
    )
    return frame


def _derived_table(spec: PlotSpec, table: LongTable, which: str) -> pd.DataFrame:
    """The bars (:data:`BARS_DEPTH`) or the fits (:data:`FITS_DEPTH`) of
    every figure, read off the RESOLVED figures — the numbers drawn, not a
    recomputation. One row per bar / fit, keyed by the figure's ITERATE
    values, the panel's facet values and the colour level."""
    from ..reduce.resolve import resolve
    from ..reduce.resolved import BIN_KIND, BIN_LABEL, COLOR, COUNT, X_HIGH, X_LOW, Y, Y_BASE

    figures = resolve(spec, table)
    rows: list[dict] = []
    for figure in figures:
        color = figure.color_factor
        temporal_x = figure.temporal_x
        for panel in figure.panels:
            keys = {**figure.figure_key, **panel.key}
            if which == BARS_DEPTH:
                stat = str(spec.histogram.stat)
                # A special slot is written by what it holds, not where it is
                # drawn: an exact bin starts and ends at its value, the NaN
                # bar has no range (bins.BinEdges owns the slots).
                exact_at = {}
                if figure.bins is not None:
                    _l, _r, kinds, labels = figure.bins.slots()
                    named = [lab for kind, lab in zip(kinds, labels) if kind == "exact"]
                    exact_at = dict(zip(named, figure.bins.exact))
                for record in panel.frame.to_dict(orient="records"):
                    row = dict(keys)
                    if color:
                        row[color] = record.get(COLOR)
                    start, end = record[X_LOW], record[X_HIGH]
                    if temporal_x is not None:
                        start, end = from_axis_ms(start).isoformat(), from_axis_ms(end).isoformat()
                    kind = record.get(BIN_KIND, "range")
                    if kind == "exact":
                        start = end = exact_at.get(record.get(BIN_LABEL))
                    elif kind == "nan":
                        start = end = None
                    row.update(bin_kind=kind, bin_start=start, bin_end=end, count=int(record[COUNT]))
                    if stat != "count":
                        row[stat] = float(record[Y]) - float(record[Y_BASE])
                    rows.append(row)
            else:
                for fit in panel.fits:
                    row = dict(keys)
                    if color and spec.regression.fit_by.value == "color":
                        row[color] = fit.level
                    data = fit.to_dict()
                    row.update({k: data[k] for k in ("n", "slope", "intercept", "r_squared", "p_value", "reason")})
                    rows.append(row)
    frame = pd.DataFrame(rows)
    Log.info(
        "[plot-data] %s of %r: %d figure(s) -> %d row(s) x %d column(s) %s",
        "bars" if which == BARS_DEPTH else "fits",
        spec.value_text,
        len(figures),
        len(frame),
        len(frame.columns),
        list(frame.columns),
        layer=LAYER,
    )
    if which == FITS_DEPTH and any(f.temporal_x is not None for f in figures):
        Log.info(
            "[plot-data] fits: x is a datetime — slope is per millisecond of wall clock",
            layer=LAYER,
        )
    return frame


def _columns(
    present: list[str], averaged: list[str], spec: PlotSpec, table: LongTable
) -> list[str]:
    """The header, in order: factors outermost-first (by hierarchy depth, then
    the table's own order; a key derived from another sits just above its source; factors
    with no depth — a variant axis, a field — after the schema), then the
    measure(s)."""
    depths = table.factor_depths
    factors = [
        name
        for name in table.factor_names
        if name in present and name not in averaged and not str(name).startswith("__")
    ]
    position = {name: index for index, name in enumerate(table.factor_names)}
    factors.sort(
        key=lambda name: (
            (0, depths[name]) if name in depths else (1, 0),
            position[name],
        )
    )
    measures = [
        name
        for name in dict.fromkeys([*spec.measures, spec.x_measure])
        if name and name in present
    ]
    return [*factors, *measures]


def _field_factor(table: LongTable) -> str | None:
    """The struct field factor (``ColName``), by its flag and never by name —
    a source that renamed it to dodge a schema key (``ColName_``) still
    has exactly one."""
    fields = [f.name for f in table.field_factors if f.name in table.frame.columns]
    return fields[0] if fields else None


def _field_levels(spec: PlotSpec, table: LongTable, name: str) -> list[Any]:
    """The field levels the file will have: the declared levels, narrowed by
    the filters on the FIELD column itself (a field picker is a filter) -- and
    by nothing else. A filter on another column that happens to empty the
    data must not also empty the header: the file still has one column per
    field, with no rows (integration suite, 2026-09-19)."""
    from dataclasses import replace

    from ..reduce.resolve import _level_rank, apply_filters

    own = [f for f in spec.filters if f.column == name]
    frame = table.frame
    if own:
        frame = apply_filters(frame, replace(spec, filters=own, location_filter=LocationFilter()))
    present = frame[name].dropna().unique().tolist()
    return sorted(present, key=lambda level: _level_rank(table, name, level))


def _wide_header(
    columns: list[str], field_name: str, levels: list[Any], spec: PlotSpec
) -> list[str]:
    """``columns`` with the field factor and the measure(s) replaced by one
    column per field level."""
    measures = _measure_columns(columns, spec)
    index = [c for c in columns if c != field_name and c not in measures]
    return [*index, *_wide_names(levels, measures, index)]


def _written(
    columns: list[str], values: list[str], comparison, suffix: str = "", names=None
) -> list[str]:
    """``columns`` as the file writes them: each of ``values`` (the columns
    holding the compared measure) named by ``compare.value_column``, plus
    ``suffix`` (a datetime measure's zone: ``M (local time)``); a stacked
    column by its variable (``names``, ``compiled.export_names``)."""
    names = names or {}

    def renamed(name: str) -> str:
        if name in names:
            return names[name]
        # A field column prefixed with the value column (`_wide_names`).
        for stacked, variable in names.items():
            if name.startswith(f"{stacked}."):
                return variable + name[len(stacked):]
        return name

    return [
        value_column(comparison, renamed(name)) + suffix if name in values else renamed(name)
        for name in columns
    ]


def _categorical_suffix(spec: PlotSpec, table: LongTable) -> str:
    """What a text measure's value column holds, said in its header
    (`categorical.measure_label`): ``Outcome, Count``, ``Outcome, % of
    records``. Nothing for a numeric measure or for category text."""
    if spec.y_measure not in table.measure_names:
        return ""
    info = table.measure(spec.y_measure)
    if info.categorical in (None, CategoricalStat.VALUE) or not info.label:
        return ""
    return f", {info.label}"


def _temporal_suffix(spec: PlotSpec, table: LongTable, comparison) -> str:
    """The zone a datetime measure's values are written in, said in its
    header, as the y title says it (``TemporalAxis.title_suffix``). Nothing
    for a number, or when compared (the values are then hours)."""
    if comparison is not None or spec.y_measure not in table.measure_names:
        return ""
    if not table.measure(spec.y_measure).temporal:
        return ""
    return TemporalAxis(mode=normalize_mode(spec.time_zone)).title_suffix


def _wide_values(
    wide: list[str], columns: list[str], field_name: str | None, spec: PlotSpec
) -> list[str]:
    """The wide header's value columns (one per field): everything that is
    not an index column. Only the y measure is compared, so an x measure's
    field columns are left out."""
    measures = _measure_columns(columns, spec)
    index = [c for c in columns if c != field_name and c not in measures]
    values = [c for c in wide if c not in index]
    if spec.x_measure:
        values = [c for c in values if not c.startswith(f"{spec.x_measure}.")]
    return values


def _measure_columns(columns: list[str], spec: PlotSpec) -> list[str]:
    wanted = [m for m in dict.fromkeys([*spec.measures, spec.x_measure]) if m]
    return [c for c in columns if c in wanted]


def _wide_names(levels: list[Any], measures: list[str], index: list[str]) -> list[str]:
    """One name per (measure, field level). The bare field name when there is
    one measure and no field is named like a factor column; otherwise
    ``<measure>.<field>`` for every column, so the header never holds two
    columns of the same name."""
    bare = [str(level) for level in levels]
    if len(measures) == 1 and not set(bare) & set(index):
        return bare
    return [f"{measure}.{level}" for measure in measures for level in bare]


def _fields_to_columns(
    frame: pd.DataFrame,
    field_name: str,
    spec: PlotSpec,
    table: LongTable,
    levels: list[Any] | None = None,
) -> pd.DataFrame:
    """Spread the field factor into one column per field — a pure reshape.

    One output row per combination of the other factor columns (a missing
    level is a level: ``dropna=False``, since coarse inputs leave whole key
    columns NULL), in the order the long rows already had. Each field's value
    lands in its own column; a record lacking a field is an empty cell.
    Two long rows for one (record, field) would mean the field was not the
    only thing distinguishing them, and is refused rather than silently
    keeping one.
    """
    from ..reduce.resolve import _level_rank

    measures = _measure_columns(list(frame.columns), spec)
    index = [c for c in frame.columns if c != field_name and c not in measures]
    fields = frame[field_name]
    if levels is None:
        levels = sorted(
            fields.dropna().unique().tolist(),
            key=lambda level: _level_rank(table, field_name, level),
        )
    if fields.isna().any():
        Log.warn(
            "[plot-data] %d row(s) have no %s and cannot be placed in a field column — dropped",
            int(fields.isna().sum()),
            field_name,
            layer=LAYER,
        )
    if index:
        ids = frame.groupby(index, dropna=False, sort=False).ngroup().to_numpy()
    else:
        ids = np.zeros(len(frame), dtype=np.int64)
    pairs = pd.DataFrame({"id": ids, "field": fields.to_numpy()})
    clash = pairs.dropna().duplicated()
    if clash.any():
        # Name the first few clashing locations: "N records" alone cannot
        # say whether the frame really holds a location twice or an index
        # column is missing from `index`.
        examples = (
            pd.concat([frame[index].reset_index(drop=True), pairs], axis=1)[clash.reindex(pairs.index, fill_value=False)]
            .head(3)
            .to_dict("records")
        )
        raise ValueError(
            f"Cannot give each {field_name} its own column: {int(clash.sum())} "
            f"record(s) hold the same field twice (index columns {index}; e.g. "
            f"{examples}). Save with one row per field instead."
        )
    count = int(ids.max()) + 1 if len(ids) else 0
    _, first = np.unique(ids, return_index=True)
    out = frame.iloc[first][index].reset_index(drop=True)
    names = iter(_wide_names(levels, measures, index))
    for measure in measures:
        values = pd.to_numeric(frame[measure], errors="coerce").to_numpy(dtype=float)
        for level in levels:
            column = np.full(count, np.nan)
            mask = (fields == level).to_numpy()
            column[ids[mask]] = values[mask]
            out[next(names)] = column
    return out


def _ordered(frame: pd.DataFrame, table: LongTable) -> pd.DataFrame:
    """Rows in the factors' declared level order, column by column — the order
    the figure's axes use (``reduce._level_rank``), so ``"02"`` precedes
    ``"10"``. Missing levels last. Vectorised per column: one factorize and a
    sort of the distinct levels, never a Python key per row."""
    from ..reduce.resolve import _level_rank

    factor_columns = [name for name in frame.columns if table.has_factor(name)]
    if frame.empty or not factor_columns:
        return frame
    ranks: dict[str, np.ndarray] = {}
    for name in factor_columns:
        codes, uniques = pd.factorize(frame[name], use_na_sentinel=True)
        ordered = sorted(range(len(uniques)), key=lambda i: _level_rank(table, name, uniques[i]))
        rank_of_code = np.empty(len(uniques) + 1, dtype=np.int64)
        for rank, code in enumerate(ordered):
            rank_of_code[code] = rank
        rank_of_code[len(uniques)] = len(uniques)  # NaN (code -1) sorts last
        ranks[name] = rank_of_code[np.where(codes < 0, len(uniques), codes)]
    order = np.lexsort([ranks[name] for name in reversed(factor_columns)])
    return frame.iloc[order]


def _describe_chain(options: DataExportOptions) -> str:
    if not options.chain:
        return "nothing collapsed"
    if options.pooled:
        return " x ".join(options.chain) + " (pooled sample)"
    return " -> ".join([*options.chain[:-1], f"{options.chain[-1]} (sample)"])


# ---------------------------------------------------------------------------
# 1-D sample curves (statistics: SPM, plan stage 13)
# ---------------------------------------------------------------------------


@takes_compiled
def sample_curves(spec: PlotSpec, table: LongTable) -> pd.DataFrame:
    """One row per SAMPLE per cell, its 1-D curve kept as an ndarray in the
    measure column: the rows a statistical parametric mapping (SPM) test sees.

    The same plan and collapse chain a 1-D band figure runs: ``reduce._plan``
    and the numpy reducer's ``reducer._chain`` (per-position means over the
    collapsed keys, deepest first). So the per-position mean across these
    rows is the band's centre (``tests/test_sample_curves.py``). Every figure
    of the fan-out goes into one frame, the figure keys as columns.

    ``spec`` must draw the measure as 1-D (a line or band kind). A scalar kind
    collapses each cell first and has no curves, so it raises ``ValueError``
    saying so. Curves of unequal length are kept, with a WARN naming the
    rows: an SPM test needs equal lengths and refuses them itself.
    """
    from collections import Counter

    from ..reduce.resolve import _plan
    from ..reduce.reducer import _chain
    from ..reduce.series_stats import cell_arrays

    plan = _plan(spec, table)
    if plan.shape is not Shape.SERIES_1D:
        raise ValueError(
            f"{spec.value_text} is drawn as {plan.shape} for kind {spec.kind}; sample curves "
            f"need a 1-D measure at a line or band kind"
        )
    steps = collapse_steps(plan.spec, plan.roles, plan.table)
    y = plan.spec.y_measure
    pieces: list[pd.DataFrame] = []
    for figure_key, group in plan.groups:
        frame = group.reset_index(drop=True)
        arrays = cell_arrays(frame[y])
        kept, arrays = _chain(frame, arrays, list(steps.pre), plan.table)
        kept = kept.copy()
        for name, value in figure_key.items():
            if name not in kept.columns:
                kept[name] = value
        kept[y] = list(arrays)
        pieces.append(kept)
    out = pd.concat(pieces, ignore_index=True) if pieces else pd.DataFrame(columns=[y])
    # Named after the variable, as "Save data" writes it (`compiled.export_names`).
    names = export_names(spec)
    out = out.rename(columns=names)
    y = names.get(y, y)
    lengths = Counter(len(a) for a in out[y])
    Log.info(
        "[sample-curves] %s: %d figure(s), %d curve(s), lengths %s, %s averaged first",
        y, len(plan.groups), len(out), dict(lengths), list(steps.pre) or "nothing", layer=LAYER,
    )
    if len(lengths) > 1:
        common = lengths.most_common(1)[0][0]
        odd = [i for i, a in enumerate(out[y]) if len(a) != common]
        Log.warn(
            "[sample-curves] %s: curves of unequal length (%s); rows %s differ from the common %d. "
            "An SPM test refuses them: time-normalise first",
            y, dict(lengths), odd[:10], common, layer=LAYER,
        )
    return out


@takes_compiled
def not_plotted_table(spec: PlotSpec, table: LongTable) -> pd.DataFrame:
    """Every value the figures leave out (``omissions``, the owner), one row
    each: the figure's ITERATE values, the item's location, the variable, the
    reason (as the popup words it) and its detail. Read off the RESOLVED
    figures, so the CSV is the popup, untruncated."""
    from ..reduce.omissions import REASON_LABELS
    from ..reduce.resolve import resolve

    rows: list[dict] = []
    for figure in resolve(spec, table):
        report = figure.omissions
        if report is None:
            continue
        for item in report.items:
            rows.append(
                {
                    **{str(k): v for k, v in figure.figure_key.items()},
                    **item.keys,
                    "variable": item.variable,
                    "reason": REASON_LABELS[item.reason],
                    "detail": item.detail,
                }
            )
    frame = pd.DataFrame(rows)
    if not frame.empty:
        tail = ["variable", "reason", "detail"]
        frame = frame[[c for c in frame.columns if c not in tail] + tail]
    Log.info("[plot-data] not plotted of %r: %d row(s)", spec.value_text, len(frame), layer=LAYER)
    return frame
