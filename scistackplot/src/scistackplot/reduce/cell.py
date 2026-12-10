"""Collapsing each CELL of a 1-D measure to a scalar, so the scalar plot kinds apply to it.

Named ``cell`` rather than ``collapse`` since 2026-09-17: *Collapse* is now the
ROLE that averages a factor's levels away (``Role.COLLAPSE``, the chain in
``roles.collapse_order``), and this module answers a different question —
one value per record, before any factor is touched. Two words for two
reductions, so neither the code nor the user confuses "median within each
trial" with "mean across trials".

A per-trial vector of step lengths is a scalar question wearing a vector: the
comparison the scientist wants is *across trials*, and the samples inside one
trial are a detail of how it was recorded. So a scalar-only kind selected on a
1-D measure means "reduce each cell to one value first", after which the measure
IS a scalar and nothing downstream needs to know otherwise.

That last clause is the design. This is a **derived table** — the third of the
family, after ``panel_assignment.with_panels`` and ``groups.apply_level_groups``
(``docs/claude/synthetic-factors.md``) — and the only one that rewrites the
MEASURE rather than adding a factor. The rejected alternative was to leave the
data alone and thread an "effective shape" through the fifteen-odd call sites
that ask ``table.shape_of(...)``: ``validate``, ``complete_roles``,
``capabilities``, ``grouping_summary``, ``reduce``, ``ylimits``, four helpers in
``codegen``. Each would then be free to disagree about what it is plotting, and
a disagreement here is not an exception — it is a figure drawn one way and
exported another.

**The kind decides.** There is no collapse toggle, so ``collapse=on`` with
``kind=line`` — a state a checkbox would allow and then have to adjudicate —
cannot be expressed. Only the statistic is a field (``PlotSpec.cell_statistic``).

**Order matters** and is fixed in ``reduce._build_plan_timed``: variants, level
groups, THIS, then ``validate`` / ``complete_roles`` / ``apply_filters``.
Before ``validate`` so that the rules refusing tick layers (a 1-D measure's x
axis is its own index) permit them once the measure is genuinely scalar, without
being touched; before the filters so a range filter on the measure filters the
collapsed value, which is the only thing it could mean; before the y-limit pass
so extents are taken over one float per record instead of every sample.

See ``docs/claude/measure-shape-and-collapse.md``.
"""

from __future__ import annotations
from ..model.boundary import takes_compiled

import time
from dataclasses import replace

import numpy as np
import pandas as pd
from scistacklog import Log

from .reduction import CollapseCells
from .series_stats import cell_array
from scicanonicalhash._cells import numeric_elements
from ..model.shape import Shape
from ..model.spec import SCALAR_KINDS, PlotSpec
from ..model.table import LongTable

LAYER = "scistackplot"


@takes_compiled
def cell_collapses(spec: PlotSpec, table: LongTable) -> bool:
    """Whether ``spec`` asks for this table's y measure to be collapsed.

    True when a scalar kind has been selected for a 1-D measure. A relational
    plot (``x_measure``) is excluded: there the pairing is per sample and the
    kind list is already ``[SCATTER, LINE]``, so collapsing both measures to one
    point per record is a coherent but different feature.
    """
    if spec.x_measure is not None:
        return False
    if spec.kind not in SCALAR_KINDS:
        return False
    if not spec.measures or spec.y_measure not in table.measure_names:
        return False
    return table.shape_of(spec.y_measure) is Shape.SERIES_1D


@takes_compiled
def effective_shape(spec: PlotSpec, table: LongTable) -> Shape:
    """The shape the FIGURE is drawn from — ``SCALAR`` when collapsing.

    ``table.shape_of`` answers what the data holds; this answers what the plot
    is. They differ only while a collapse is in effect, and the capability
    report deliberately carries both (the kind list is computed from the raw
    shape, or LINE and BAND would vanish the moment a violin was selected).
    """
    if cell_collapses(spec, table):
        return Shape.SCALAR
    return table.shape_of(spec.y_measure) if spec.measures else Shape.UNKNOWN


@takes_compiled
def collapse_step(spec: PlotSpec, table: LongTable) -> CollapseCells | None:
    """The cell collapse ``spec`` asks of this table, or None
    (:func:`cell_collapses`): what :func:`apply_cell_collapse` applies and
    ``codegen`` prints (``export.reduction_code.emit_collapse_cells``)."""
    if not cell_collapses(spec, table):
        return None
    info = table.measure(spec.y_measure)
    return CollapseCells(
        measure=spec.y_measure,
        statistic=spec.cell_statistic,
        exploded=bool(info.exploded),
        index_column=table.index_column if info.exploded else None,
        label=spec.value_text,
    )


@takes_compiled
def apply_cell_collapse(spec: PlotSpec, table: LongTable) -> LongTable:
    """Reduce the y measure's 1-D cells to one value each, or return ``table``.

    Returns the table untouched unless :func:`collapses` — a project that never
    puts a vector on a violin pays nothing.
    """
    step = collapse_step(spec, table)
    if step is None:
        return table

    measure = step.measure
    statistic = step.statistic
    started = time.perf_counter()
    frame = table.frame

    if not step.exploded:
        _warn_non_numeric_cells(frame[measure], measure)
    # The rule is the step's (reduction.CollapseCells); codegen prints it.
    collapsed, rows, samples, cell_nans = step.apply(frame)
    partial = 0 if cell_nans is None else len(cell_nans)

    empty = int(collapsed[measure].isna().sum()) if len(collapsed) else 0

    # INFO, not DEBUG: this is the line that says a violin is drawn from means
    # rather than from samples, and — with the sample count — the one that tells
    # "the vectors were empty" apart from "the filter removed everything". One
    # line per resolve; the phase timer beside it reports the same elapsed.
    Log.info(
        "collapsed 1-D measure %r to scalar by %s: %d row(s) from %d sample(s) "
        "in %.3fs; %d record(s) averaged over fewer elements (NaN inside)",
        measure,
        statistic,
        rows,
        samples,
        time.perf_counter() - started,
        partial,
        layer=LAYER,
    )
    if empty:
        # Kept as NaN rows, never dropped: dropping would change the level
        # counts the factor summary reports, so "this trial recorded nothing"
        # would read as "this trial does not exist".
        #
        # DEBUG: SOME empty cells are ordinary data (78 WARNs in scistack.log
        # 2026-10-19). The case worth a WARN — nothing at all to draw — is
        # `all_nan_warning`'s, over the post-filter rows.
        Log.debug(
            "%d of %d row(s) of %r collapsed to NaN (empty or all-NaN cells) — "
            "kept as gaps",
            empty,
            rows,
            measure,
            layer=LAYER,
        )

    measures = [
        replace(info, shape=Shape.SCALAR, exploded=False)
        if info.name == measure
        else info
        for info in table.measures
    ]
    return replace(
        table,
        frame=collapsed,
        measures=measures,
        # "Not plotted" lists these (omissions.cell_nans): averaged over fewer
        # elements than the cell holds. Filtered there like `absent`.
        cell_nans=cell_nans,
        # The within-observation axis belongs to the samples that are now gone.
        # Left in place it would be an ordinary column of a scalar table, i.e. a
        # factor-shaped thing with one level per sample position.
        index_column=None,
    )


def _unreadable(value) -> bool:
    """A non-empty array or list holding no readable numbers."""
    if isinstance(value, np.ndarray):
        if value.ndim == 0 or not value.size or value.dtype.kind in "biuf":
            return False
    elif not isinstance(value, (list, tuple)) or not value:
        return False
    return numeric_elements(value) is None


def _warn_non_numeric_cells(values: pd.Series, measure: str) -> None:
    """WARN when cells of the measure hold arrays or lists that are not
    numbers (text, complex, datetimes, ragged nesting): they collapse to NaN
    gaps (``cell_array``), never to a crash, and the log says how many and
    shows a few.

    "Not numbers" is ``scicanonicalhash._cells.numeric_elements``'s rule, the
    one ``cell_array`` reads with, so this count and the gaps cannot
    disagree. A numeric ndarray costs one dtype check per cell.
    """
    bad = [v for v in values if _unreadable(v)]
    if bad:
        examples = [str(np.asarray(v, dtype=object).ravel()[0])[:40] for v in bad[:3]]
        Log.warn(
            "%d cell(s) of %r hold non-numeric values and are drawn as gaps "
            "(e.g. %s)",
            len(bad),
            measure,
            examples,
            layer=LAYER,
        )


def _cell_is_nan(value) -> bool:
    """One object-dtype cell holds no number: None, NaN, an empty or all-NaN
    array. A value that is not numeric at all (a string) is NOT NaN — this
    must never warn about data it cannot read."""
    if value is None:
        return True
    if isinstance(value, (np.ndarray, list, tuple)):
        array = cell_array(value)
        return array.size == 0 or bool(np.isnan(array).all())
    try:
        return bool(np.isnan(float(value)))
    except (TypeError, ValueError):
        return False


def all_nan_warning(frame: pd.DataFrame, measure: str, name: str | None = None) -> str | None:
    """The message when every value of ``measure`` in ``frame`` is NaN, or None.

    The one owner of "this plot has nothing to draw because the data is all
    NaN" — logged as a WARN and returned for the GUI to show as a popup.
    ``frame`` is the POST-filter frame, so the answer is about what the user
    is plotting, not columns they filtered away. A frame with no rows is a
    different case (filtered to nothing) and returns None. Scalar cells and
    1-D cells (arrays, empty arrays) are both handled. ``name`` is what the
    message calls the column (its variables, ``CompiledSpec.value_text``).
    """
    if measure not in frame.columns or frame.empty:
        return None
    column = frame[measure]
    if column.dtype == object:
        all_nan = all(_cell_is_nan(value) for value in column)
    else:
        all_nan = bool(column.isna().all())
    if not all_nan:
        return None
    message = (
        f"Every value of {name or measure!r} is NaN in the {len(frame)} row(s) being "
        f"plotted — there is nothing to draw. Check the function that saved it."
    )
    Log.warn("all-NaN measure: %s", message, layer=LAYER)
    return message


@takes_compiled
def cell_collapse_note(spec: PlotSpec, table: LongTable) -> str | None:
    """One line naming the collapse, for a figure's notes, or None.

    The figure must say that its points are summaries — a violin of trial means
    and a violin of raw samples look identical and mean entirely different
    things.
    """
    if not cell_collapses(spec, table):
        return None
    return (
        f"Each {spec.value_text} vector collapsed to its "
        f"{spec.cell_statistic} before plotting."
    )
