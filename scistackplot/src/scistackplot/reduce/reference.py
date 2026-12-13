"""Axis lines from scalar variables — the ONE owner (layers plan, Stage 6).

"Plot the timeseries of an angle and overlay a vertical line showing where
x = the peak angle" (user, 2026-12-08). Since 2026-12-10 the variable may
also be a 1-D vector per record, its elements EVENT positions ("heel strikes
at 1.2, 2.3 and 3.5 s"): one line per element, on that record's trace
(plan-plot-per-layer-reduction, Stage 5). An axis-line LAYER (``PlotKind.AXIS_LINE``,
compiled to :class:`~scistackplot.model.compiled.AxisLine`) names a scalar
variable and one variant of it; its values are drawn as lines across a panel's axis, never as marks.

How its values reach the figure: ``reduce.layers`` loads the variable like
any slot (narrowed to its variant), and :func:`join_reference` broadcasts them
onto the stacked rows on the schema keys it is recorded at — a subject-level value
lands on every one of that subject's traces, a trial-level value on its own
trial. It joins as a scalar MEASURE, so it never takes a role.

How many lines (:func:`reference_marks`), per panel, per series the figure
draws (its colour level and its uncoloured identity, e.g. the trial):

* one value in the series → one line, in the series' colour and shade;
* several (Summary averaged the trials, or the variable is finer than the
  series) → a mean line and an error band (``spec.aggregate``), in the
  series' colour — the same statistics a band draws (``series_stats``);
* every series sharing one value (a subject-level value in a per-subject
  figure) → ONE neutral line.

Refused, with a reason (:func:`reference_problem`): a variable not loaded, not
scalar, or whose declared unit differs from the axis it would be drawn on.
"""

from __future__ import annotations
from ..model.boundary import takes_compiled

from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from scistacklog import Log

from ..model.shape import Shape
from ..model.compiled import AxisLine
from ..model.spec import PlotSpec
from ..model.table import LongTable, MeasureInfo

LAYER = "scistackplot"

#: The colour of a line every series shares (no colour level of its own).
NEUTRAL_COLOR = "#555555"
#: The opacity of a reference band (mean ± error).
BAND_ALPHA = 0.18
#: How a composed series id is joined (``resolve.SERIES_SEPARATOR``).
_SEPARATOR = " | "


@dataclass(frozen=True)
class ReferenceMark:
    """One drawn axis line, and its band when ``low``/``high`` are set."""

    variable: str
    axis: str
    value: float
    #: The colour level of the series it belongs to, or None (neutral).
    color_level: Any = None
    #: The uncoloured series id (``__dash``) it is shaded by, or None.
    dash_id: str | None = None
    #: The factor ``color_level`` is a level of when the LINE is coloured by
    #: its own factor (``Layer.colour_by``; ``render.base.reference_color``
    #: then reads ``ResolvedPlot.reference_colors``). None: ``color_level``
    #: is the level of the trace it sits on.
    color_factor: str | None = None
    low: float | None = None
    high: float | None = None
    n: int = 1
    #: A SHADED REGION from ``low`` to ``high`` (``Layer.span``): no line is
    #: drawn at ``value`` (its middle).
    span: bool = False
    #: The layer's own colour (``Layer.colour``), which wins over the
    #: trace's; and a region's opacity. None: not set.
    colour: str | None = None
    opacity: float | None = None

    def to_dict(self) -> dict:
        out = {
            "variable": self.variable,
            "axis": self.axis,
            "value": self.value,
            "color_level": None if self.color_level is None else str(self.color_level),
            "dash_id": self.dash_id,
            "low": self.low,
            "high": self.high,
            "n": self.n,
        }
        # Written only when set, so a line in its trace's colour reads as
        # it always did (the one-layer golden snapshots).
        if self.color_factor is not None:
            out["color_factor"] = self.color_factor
        if self.span:
            out["span"] = True
            out["opacity"] = self.opacity
        if self.colour is not None:
            out["colour"] = self.colour
        return out


#: A shaded region's opacity as a share of its layer's Opacity: it lies
#: under the marks and must not read as one of them (0.85 -> about 0.26).
SPAN_OPACITY = 0.3


def spans_of(value: Any, mode: str) -> "np.ndarray":
    """One record's shaded regions as a flat float array ``start, end,
    start, end, …`` (THE one owner of ``Layer.span``'s two readings):

    ``"mask"``
        one true / false (non-zero / zero) value per sample along the axis.
        Each run of true is one region, from half a sample before its first
        sample to half a sample after its last, so a single true sample is
        a region one sample wide and two touching runs meet. Positions are
        sample numbers from 0, as a 1-D variable's own x axis is.
    ``"pairs"``
        the positions themselves, already ``start, end, start, end, …`` (an
        N x 2 array reads the same). An odd one out at the end is dropped.

    Empty for no value, or one that is not numbers."""
    if value is None:
        return np.empty(0, dtype=float)
    try:
        array = np.asarray(value, dtype=float)
    except (TypeError, ValueError):
        return np.empty(0, dtype=float)
    if mode == "pairs":
        flat = array.ravel()
        flat = flat[: len(flat) - len(flat) % 2]
        pairs = flat.reshape(-1, 2)
        pairs = pairs[~np.isnan(pairs).any(axis=1)]
        return np.sort(pairs, axis=1).ravel()
    on = np.nan_to_num(array.ravel(), nan=0.0) != 0
    if not on.any():
        return np.empty(0, dtype=float)
    edges = np.diff(np.concatenate([[0], on.astype(int), [0]]))
    starts, ends = np.flatnonzero(edges == 1), np.flatnonzero(edges == -1) - 1
    return np.column_stack([starts - 0.5, ends + 0.5]).ravel().astype(float)


def _span_marks(rows: pd.DataFrame, ref: AxisLine, keys: list[str]) -> list[ReferenceMark]:
    """The shaded regions of ``ref`` over one panel's rows: one per
    ``start, end`` pair of each record (the cells are ``spans_of``'s flat
    pairs), once per location of ``keys`` however many traces it was
    broadcast onto, and once per distinct region. Never averaged, and in
    the layer's own colour (or its Colour by label's), never a trace's."""
    own = [k for k in keys if k in rows.columns]
    located = rows.drop_duplicates(subset=own) if own else rows.iloc[:1]
    label_column = colour_column(ref.variable)
    labelled = bool(getattr(ref, "colour_by", None)) and label_column in located.columns
    opacity = SPAN_OPACITY * (ref.alpha if ref.alpha is not None else 1.0)
    seen: set = set()
    marks: list[ReferenceMark] = []
    for position, cell in enumerate(located[ref.variable]):
        if not isinstance(cell, np.ndarray):
            continue
        labels = tuple(located[label_column].iloc[position] or ()) if labelled else ()
        for index in range(len(cell) // 2):
            start, end = float(cell[2 * index]), float(cell[2 * index + 1])
            label = labels[2 * index] if 2 * index < len(labels) else None
            if (start, end, label) in seen:
                continue
            seen.add((start, end, label))
            marks.append(
                ReferenceMark(
                    variable=ref.variable, axis=ref.axis, value=(start + end) / 2,
                    low=start, high=end, span=True, opacity=opacity, colour=ref.colour,
                    color_level=label, color_factor=ref.colour_by if label is not None else None,
                )
            )
    return marks


def colour_column(variable: str) -> str:
    """The frame column holding an axis line's own colour labels: one tuple
    per row, parallel to that row's event positions (``Layer.colour_by``).
    The one owner of the name; never a factor or a measure."""
    return f"{variable}__colour"


def join_reference(
    table: LongTable,
    variable: str,
    keys: list[str],
    values: pd.DataFrame,
    *,
    vector: bool = False,
    labels: str | None = None,
) -> LongTable:
    """``table`` with ``variable`` broadcast onto its rows on ``keys``, as a
    scalar measure, or (``vector``) a 1-D one: each row's cell the record's
    event positions as a float array. ``values`` has ``[*keys, variable]``
    (a covariate's frame). Keys are matched as text, as every level is. Rows
    with no value get NaN, counted in the log.

    ``labels`` names a column of ``values`` holding, per row, the colour
    label of each event (a tuple parallel to the positions): it is joined
    the same way into :func:`colour_column`.

    ``values`` is expected to hold one row per location of ``keys``. More
    (a variable recorded FINER than these rows that the caller did not
    gather) keeps the first and says how many were dropped."""
    frame = table.frame
    on = [k for k in keys if k in frame.columns]
    if not keys and len(values) == 1:
        # One record for the whole dataset (a result of a comparison across
        # it): it has no key to be placed by and belongs on every row.
        joined = frame.copy()
        cell = values[variable].iloc[0]
        cells = [_events(cell) if vector else cell] * len(joined)
        joined[variable] = (
            pd.Series(cells, index=frame.index, dtype=object) if vector
            else pd.to_numeric(pd.Series(cells, index=frame.index), errors="coerce")
        )
        if labels is not None:
            joined[colour_column(variable)] = pd.Series([values[labels].iloc[0]] * len(joined), index=frame.index, dtype=object)
        Log.info("[reference] %r has one record for the whole dataset: on every row", variable, layer=LAYER)
        from dataclasses import replace as _replace

        measures = [m for m in table.measures if m.name != variable]
        measures.append(MeasureInfo(name=variable, shape=Shape.SERIES_1D if vector else Shape.SCALAR, keys=[]))
        return _replace(table, frame=joined, measures=measures)
    if not on:
        Log.warn(
            "[reference] %r is keyed by %s, none of which this table has — not joined",
            variable, keys, layer=LAYER,
        )
        return table
    one_per = values.drop_duplicates(subset=on)
    if len(one_per) < len(values):
        Log.warn(
            "[reference] %r: %d of %d record(s) dropped, it is recorded per %s and "
            "this figure's rows per %s (the first of each is kept)",
            variable, len(values) - len(one_per), len(values), list(keys), on, layer=LAYER,
        )
    lookup = {tuple(str(row[k]) for k in on): row[variable] for _, row in one_per.iterrows()}
    composed = list(zip(*(frame[k].astype(str) for k in on)))
    joined = frame.copy()
    if labels is not None:
        label_of = {tuple(str(row[k]) for k in on): row[labels] for _, row in one_per.iterrows()}
        joined[colour_column(variable)] = pd.Series(
            [label_of.get(t) for t in composed], index=frame.index, dtype=object
        )
    if vector:
        cells = [_events(lookup.get(t)) for t in composed]
        joined[variable] = pd.Series(cells, index=frame.index, dtype=object)
        missing = sum(cell is None for cell in cells)
    else:
        joined[variable] = pd.to_numeric(pd.Series([lookup.get(t) for t in composed], index=frame.index), errors="coerce")
        missing = int(joined[variable].isna().sum())
    Log.info(
        "[reference] %r joined on %s: %d of %d row(s) have a value",
        variable, on, len(joined) - missing, len(joined), layer=LAYER,
    )
    measures = [m for m in table.measures if m.name != variable]
    measures.append(
        MeasureInfo(name=variable, shape=Shape.SERIES_1D if vector else Shape.SCALAR, keys=list(on))
    )
    from dataclasses import replace

    return replace(table, frame=joined, measures=measures)


def _events(value: Any) -> "np.ndarray | None":
    """A record's event positions as a float array (NaNs dropped), or None
    for no value."""
    if value is None:
        return None
    try:
        array = np.asarray(value, dtype=float).ravel()
    except (TypeError, ValueError):
        return None
    return array[~np.isnan(array)]


#: Why event lines are not drawn over averaged records.
EVENTS_AVERAGED = (
    "{variable} holds several events per record, drawn one line each on the "
    "record's own trace; this figure averages its records (Summary), so there "
    "is no trace to draw them on. Draw Individual records to see them."
)


@takes_compiled
def reference_problem(spec: PlotSpec, table: LongTable, ref: AxisLine) -> str | None:
    """Why ``ref`` cannot be drawn on this figure, or None."""
    if ref.variable not in table.measure_names:
        return f"{ref.variable} is not loaded with this figure."
    shape = table.shape_of(ref.variable)
    if shape is Shape.SERIES_1D:
        # Event LINES sit on a record's own trace. A shaded region belongs
        # to no trace, so it is drawn over averaged records too.
        if spec.figure_level is not None and spec.summary and not getattr(ref, "span", None):
            return EVENTS_AVERAGED.format(variable=ref.variable)
    elif shape is not Shape.SCALAR:
        return f"{ref.variable} is not one number per record, so it has no single line to draw."
    from ..model.compiled import stacked_variables

    # The variables on that axis, never the stack's own `y` / `x` column
    # (which has no unit): found 2026-12-09, a kg line passed a deg axis.
    for against in stacked_variables(spec, ref.axis):
        mine, theirs = table.unit_of(ref.variable), table.unit_of(against)
        if mine and theirs and mine != theirs:
            return (
                f"{ref.variable} is in {mine} and the {ref.axis} axis ({against}) in "
                f"{theirs}: its lines would be drawn on the wrong scale."
            )
    return None


def _own_coloured_marks(
    rows: pd.DataFrame, ref: AxisLine, own_colour: str, keys: list[str]
) -> list[ReferenceMark]:
    """The lines of an axis line coloured by ITS OWN factor
    (``Layer.colour_by``): one per event, once per location of ``keys``
    however many traces the events were broadcast onto, each in its label's
    colour rather than a trace's. Never averaged."""
    own = [k for k in keys if k in rows.columns]
    located = rows.drop_duplicates(subset=own) if own else rows.iloc[:1]
    marks: list[ReferenceMark] = []
    for cell, labels in zip(located[ref.variable], located[own_colour]):
        if not isinstance(cell, np.ndarray):
            continue
        labels = tuple(labels) if labels is not None else ()
        for index, value in enumerate(cell):
            label = labels[index] if index < len(labels) else None
            marks.append(
                ReferenceMark(
                    variable=ref.variable, axis=ref.axis, value=float(value),
                    color_level=label, color_factor=ref.colour_by if label is not None else None,
                )
            )
    return marks


def reference_colours(spec: PlotSpec, table: LongTable, colors) -> dict[str, dict[str, str]]:
    """``{factor: {level text: #rrggbb}}`` for every axis line coloured by
    its own factor, over the WHOLE table (so a level keeps its colour in
    every figure). A pinned colour wins (``colors``: the plot's ``colors``
    over the project's ``[colors]``, looked up under ``Variable.Column``
    then the factor's name); every other level takes the palette's colour
    at its position among the levels, sorted as text."""
    from ..render.base import mark_palette, palette_color

    out: dict[str, dict[str, str]] = {}
    for ref in spec.references:
        column = colour_column(ref.variable)
        factor = getattr(ref, "colour_by", None)
        if not factor or column not in table.frame.columns:
            continue
        levels = sorted({str(label) for cell in table.frame[column] if cell for label in cell if label is not None})
        palette = mark_palette(spec.style.palette, len(levels))
        things = [key for key in (getattr(ref, "colour_label", None), factor) if key]
        painted: dict[str, str] = {}
        for position, level in enumerate(levels):
            pinned = next(
                (colors.levels[t][level][0] for t in things if level in colors.levels.get(t, {})), None
            ) if colors is not None else None
            painted[level] = pinned or palette_color(position, palette)
        out[factor] = painted
        Log.debug("[reference] %s coloured by %s: %s", ref.variable, factor, painted, layer=LAYER)
    return out


def _error(values: np.ndarray, spec: PlotSpec) -> tuple[float, float, float]:
    from .series_stats import position_stats

    centre, low, high, _ = position_stats(
        [np.array([v]) for v in values], spec.aggregate.statistic, spec.aggregate.error
    )
    return float(centre[0]), float(low[0]), float(high[0])


@takes_compiled
def reference_marks(
    spec: PlotSpec,
    rows: pd.DataFrame,
    ref: AxisLine,
    *,
    color: str | None,
    uncoloured: list[str],
    keys: list[str] = (),
) -> list[ReferenceMark]:
    """The lines ``ref`` draws over one panel's ``rows`` (pre-reduction).

    ``color`` is the factor that colours the marks, ``uncoloured`` the other
    series layers, outermost first, exactly as the marks' ``__dash`` id is
    composed — so a line finds its trace's colour and shade.
    ``keys`` are the schema keys the variable is recorded at
    (``MeasureInfo.keys``): one value per location of those, however many
    rows (samples, finer records) it was broadcast onto.
    """
    if ref.variable not in rows.columns or rows.empty:
        return []
    if getattr(ref, "span", None):
        return _span_marks(rows, ref, list(keys))
    own_colour = colour_column(ref.variable)
    if getattr(ref, "colour_by", None) and own_colour in rows.columns:
        return _own_coloured_marks(rows, ref, own_colour, keys)
    by = [c for c in ([color] if color else []) + list(uncoloured) if c in rows.columns]
    marks: list[ReferenceMark] = []
    groups = rows.groupby(by, sort=False, dropna=False) if by else [((), rows)]
    for key, group in groups:
        key = key if isinstance(key, tuple) else (key,)
        named = dict(zip(by, key))
        own = [k for k in keys if k in group.columns]
        located = group.drop_duplicates(subset=own) if own else group.iloc[:1]
        dash_parts = [str(named[c]) for c in uncoloured if c in named]
        common = dict(
            variable=ref.variable,
            axis=ref.axis,
            color_level=named.get(color) if color else None,
            dash_id=_SEPARATOR.join(dash_parts) if dash_parts else None,
            colour=getattr(ref, "colour", None),
        )
        cells = located[ref.variable]
        if len(cells) and cells.map(lambda c: isinstance(c, np.ndarray)).any():
            # Event positions (a 1-D variable): one line per element of each
            # record, in the record's series colour; never averaged.
            for cell in cells:
                if isinstance(cell, np.ndarray):
                    marks.extend(ReferenceMark(value=float(v), **common) for v in cell)
            continue
        values = pd.to_numeric(cells, errors="coerce").dropna()
        if values.empty:
            continue
        distinct = values.to_numpy(dtype=float)
        if len(distinct) == 1:
            marks.append(ReferenceMark(value=float(distinct[0]), **common))
        else:
            centre, low, high = _error(distinct, spec)
            marks.append(
                ReferenceMark(value=centre, low=low, high=high, n=len(distinct), **common)
            )
    if len(marks) > 1 and len({m.value for m in marks}) == 1 and all(m.low is None for m in marks):
        # Every series shares the value (a coarser variable): one neutral line.
        marks = [
            ReferenceMark(
                variable=ref.variable, axis=ref.axis, value=marks[0].value, colour=getattr(ref, "colour", None)
            )
        ]
    return marks
