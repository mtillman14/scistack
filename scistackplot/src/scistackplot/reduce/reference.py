"""Axis lines from scalar variables — the ONE owner (layers plan, Stage 6).

"Plot the timeseries of an angle and overlay a vertical line showing where
x = the peak angle" (user, 2026-12-08). An axis-line LAYER (``PlotKind.AXIS_LINE``,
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
    low: float | None = None
    high: float | None = None
    n: int = 1

    def to_dict(self) -> dict:
        return {
            "variable": self.variable,
            "axis": self.axis,
            "value": self.value,
            "color_level": None if self.color_level is None else str(self.color_level),
            "dash_id": self.dash_id,
            "low": self.low,
            "high": self.high,
            "n": self.n,
        }


def join_reference(
    table: LongTable, variable: str, keys: list[str], values: pd.DataFrame
) -> LongTable:
    """``table`` with ``variable`` broadcast onto its rows on ``keys``, as a
    scalar measure. ``values`` has ``[*keys, variable]`` (a covariate's frame).
    Keys are matched as text, as every level is. Rows with no value get NaN,
    counted in the log."""
    frame = table.frame
    on = [k for k in keys if k in frame.columns]
    if not on:
        Log.warn(
            "[reference] %r is keyed by %s, none of which this table has — not joined",
            variable, keys, layer=LAYER,
        )
        return table
    lookup = {
        tuple(str(row[k]) for k in on): row[variable]
        for _, row in values.drop_duplicates(subset=on).iterrows()
    }
    composed = list(zip(*(frame[k].astype(str) for k in on)))
    joined = frame.copy()
    joined[variable] = pd.to_numeric(pd.Series([lookup.get(t) for t in composed], index=frame.index), errors="coerce")
    missing = int(joined[variable].isna().sum())
    Log.info(
        "[reference] %r joined on %s: %d of %d row(s) have a value",
        variable, on, len(joined) - missing, len(joined), layer=LAYER,
    )
    measures = [m for m in table.measures if m.name != variable]
    measures.append(MeasureInfo(name=variable, shape=Shape.SCALAR, keys=list(on)))
    from dataclasses import replace

    return replace(table, frame=joined, measures=measures)


@takes_compiled
def reference_problem(spec: PlotSpec, table: LongTable, ref: AxisLine) -> str | None:
    """Why ``ref`` cannot be drawn on this figure, or None."""
    if ref.variable not in table.measure_names:
        return f"{ref.variable} is not loaded with this figure."
    if table.shape_of(ref.variable) is not Shape.SCALAR:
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
    by = [c for c in ([color] if color else []) + list(uncoloured) if c in rows.columns]
    marks: list[ReferenceMark] = []
    groups = rows.groupby(by, sort=False, dropna=False) if by else [((), rows)]
    for key, group in groups:
        key = key if isinstance(key, tuple) else (key,)
        named = dict(zip(by, key))
        own = [k for k in keys if k in group.columns]
        located = group.drop_duplicates(subset=own) if own else group.iloc[:1]
        values = pd.to_numeric(located[ref.variable], errors="coerce").dropna()
        if values.empty:
            continue
        distinct = values.to_numpy(dtype=float)
        dash_parts = [str(named[c]) for c in uncoloured if c in named]
        common = dict(
            variable=ref.variable,
            axis=ref.axis,
            color_level=named.get(color) if color else None,
            dash_id=_SEPARATOR.join(dash_parts) if dash_parts else None,
        )
        if len(distinct) == 1:
            marks.append(ReferenceMark(value=float(distinct[0]), **common))
        else:
            centre, low, high = _error(distinct, spec)
            marks.append(
                ReferenceMark(value=centre, low=low, high=high, n=len(distinct), **common)
            )
    if len(marks) > 1 and len({m.value for m in marks}) == 1 and all(m.low is None for m in marks):
        # Every series shares the value (a coarser variable): one neutral line.
        marks = [ReferenceMark(variable=ref.variable, axis=ref.axis, value=marks[0].value)]
    return marks
