"""The reduction a figure went through, as typed steps (design review 06, P2).

``reduce`` APPLIES each step; ``export.reduction_code`` PRINTS it as plain
pandas, one emitter per step type. A step type that lives here is therefore
defined once: the rule is the step's own method, and codegen prints the same
rule rather than re-deriving it. :attr:`ResolvedPlot.reduction` records the
plan a figure was built with; the renderers ignore it.

Migrated so far (one step type per change, each held to "export equals
preview" by the export tests):

* :class:`LocationMask` — ``spec.location_filter``;
* :class:`ValueFilter` — one entry of ``spec.filters``;
* :class:`MatchKeys` — one pair of ``spec.key_matches``;
* :class:`CollapseCells` — a 1-D measure drawn by a scalar kind
  (``cell.collapse_step``);
* :class:`CategoricalRewrite` — a text measure as numbers
  (``categorical.categorical_step``);
* ``compare.ComparisonPlan`` — compare to a reference level (its own module,
  planned per figure);
* :class:`CollapseLevels` — one pass of the collapse chain
  (``chain.collapse_passes``).

Histogram bins are not a step: ``bins.py`` keeps their rules as source text
(``EDGES_SOURCE``, ``BARS_SOURCE``) that the preview executes and the export
embeds verbatim, which is the same one-owner guarantee by another route.
"""

from __future__ import annotations
from ..model.boundary import takes_compiled

from dataclasses import dataclass, field
from typing import Any, Callable, Union

import numpy as np
import pandas as pd

from ..model.compiled import LAYER_FACTOR
from ..model.spec import KEY_MATCH_DIFFER, CategoricalStat, Filter, LocationFilter, PlotSpec, Statistic
from ..model.table import category_text
from .compare import ComparisonPlan
from scicanonicalhash._cells import nan_count
from scifor.derived import both_known, same_text
from scistacklog import Log

from .series_stats import cell_arrays, collapse_cells

LAYER = "scistackplot"


@dataclass(frozen=True)
class LocationMask:
    """Keep the rows ``location_filter`` selects (``resolve._location_mask``;
    semantics in docs/claude/location-filter-semantics.md)."""

    location_filter: LocationFilter


@dataclass(frozen=True)
class ValueFilter:
    """Keep the rows one :class:`~scistackplot.model.spec.Filter` keeps.

    Level membership is compared AS TEXT (a picker's selection crosses JSON as
    strings while the column may hold ``1`` or ``"01"``); the bounds compare
    the column coerced to numbers, so a non-number never passes a bound.
    A column the frame lacks constrains nothing (a spec outlives its table).
    """

    column: str
    include: tuple[str, ...] | None = None
    exclude: tuple[str, ...] | None = None
    minimum: float | None = None
    maximum: float | None = None
    #: Only these layers' rows are filtered; the others pass (None: every
    #: row). A filter on a plotted variable bounds the stacked ``y`` / ``x``
    #: of the layers plotting it (``compiled.LayerFilter``).
    layers: tuple[str, ...] | None = None
    #: The variable it bounds, for the generated comment (presentation only).
    label: str | None = field(default=None, compare=False)

    @classmethod
    def of(cls, flt: Filter) -> "ValueFilter":
        """The step for one spec filter; level lists become sorted text, so
        one spec always prints byte-identical code."""
        return cls(
            column=flt.column,
            include=_texts(flt.include),
            exclude=_texts(flt.exclude),
            minimum=flt.minimum,
            maximum=flt.maximum,
            layers=getattr(flt, "layers", None),
            label=getattr(flt, "variable", None),
        )

    def mask(self, frame: pd.DataFrame) -> pd.Series:
        """The rows of ``frame`` this filter keeps (all of them when the
        column is absent)."""
        keep = pd.Series(True, index=frame.index)
        if self.column not in frame.columns:
            return keep
        column = frame[self.column]
        if self.include is not None:
            keep &= column.astype(str).isin(self.include)
        if self.exclude is not None:
            keep &= ~column.astype(str).isin(self.exclude)
        if self.minimum is not None:
            keep &= pd.to_numeric(column, errors="coerce") >= self.minimum
        if self.maximum is not None:
            keep &= pd.to_numeric(column, errors="coerce") <= self.maximum
        if self.layers is not None and LAYER_FACTOR in frame.columns:
            keep |= ~frame[LAYER_FACTOR].astype(str).isin(self.layers)
        return keep


@dataclass(frozen=True)
class MatchKeys:
    """Keep the rows whose ``left`` and ``right`` keys AGREE
    (``PlotSpec.key_matches``): ``MuscleSide == side`` keeps each sided
    muscle on its own leg's gait cycles only. With ``equal=False`` the rows
    whose keys DIFFER are kept (each muscle on the other leg's cycles).

    Compared as text, like every level that crosses JSON. A row missing
    either key is KEPT: the pair says two keys must not disagree, and a row
    of another layer with no ``MuscleSide`` has nothing to disagree with
    (dropping it would empty every layer the pair was not written for). A
    column the frame lacks constrains nothing (a spec outlives its table).
    """

    left: str
    right: str
    equal: bool = True

    @classmethod
    def of(cls, pair: "tuple[str, ...] | list[str]") -> "MatchKeys":
        """One ``PlotSpec.key_matches`` entry (``spec.key_match`` wrote it)."""
        return cls(str(pair[0]), str(pair[1]), not (len(pair) > 2 and pair[2] == KEY_MATCH_DIFFER))

    @property
    def sign(self) -> str:
        """``=`` or ``≠``, for a log line or a caption."""
        return "=" if self.equal else "≠"

    @property
    def text(self) -> str:
        """``MuscleSide = side``: how the pair reads in a log or a caption."""
        return f"{self.left} {self.sign} {self.right}"

    def text_as(self, display: "Callable[[str], str]") -> str:
        """:attr:`text` with each key CALLED what ``display`` says
        (``LongTable.display_of``): ``MuscleSide = SegmentedEMG.side``, for
        a caption a person reads. Logs and warnings keep the raw names."""
        return f"{display(self.left)} {self.sign} {display(self.right)}"

    def applies(self, columns: "pd.Index | list[str]") -> bool:
        return self.left in columns and self.right in columns

    def mask(self, frame: pd.DataFrame) -> pd.Series:
        """The rows of ``frame`` this pair keeps (all of them when either
        column is absent)."""
        if not self.applies(frame.columns):
            return pd.Series(True, index=frame.index)
        left, right = frame[self.left], frame[self.right]
        same = self.same(frame)
        return left.isna() | right.isna() | (same if self.equal else ~same)

    def same(self, frame: pd.DataFrame) -> pd.Series:
        """Whether the two keys hold the same TEXT on each row of ``frame``
        (which has both columns; ``scifor.derived.same_text``, the one owner):
        :meth:`mask` filters by it (``where=``) and a comparison key
        (``reduce.derived_keys``) names its two outcomes. A row missing
        either key is False here; each reader decides what that means."""
        return same_text(frame[self.left], frame[self.right])

    def known(self, frame: pd.DataFrame) -> pd.Series:
        """The rows of ``frame`` that have BOTH keys: the ones :meth:`same`
        says something about."""
        return both_known(frame[self.left], frame[self.right])


#: The columns ``CollapseCells.apply`` adds to its partial-NaN rows: NaN
#: elements, and all elements, of the record's cell (``LongTable.cell_nans``).
CELL_NAN_COLUMN = "__nan"
CELL_SIZE_COLUMN = "__size"


@dataclass(frozen=True)
class CollapseCells:
    """A 1-D measure reduced to one value per record by its ``statistic``,
    because a scalar kind was picked for it (``cell.cell_collapses`` decides).

    A cell is read by ``series_stats.cell_array``: an array or list of
    numbers is its samples; anything else (a lone number, None, a text array)
    has none and collapses to NaN, kept as a gap. NaN samples are skipped, as
    in pandas' ``Series.mean()``. ``exploded``: the source already holds one
    row per SAMPLE, with ``index_column`` as the within-record axis; the rows
    of one record (every other column equal) collapse into one row.
    """

    measure: str
    statistic: Statistic
    exploded: bool = False
    index_column: str | None = None
    #: What the generated comment calls the column (its variables,
    #: ``CompiledSpec.value_text``); presentation only, not part of the step.
    label: str | None = field(default=None, compare=False)

    def apply(
        self, frame: pd.DataFrame
    ) -> tuple[pd.DataFrame, int, int, "pd.DataFrame | None"]:
        """The collapsed frame, its row count, the samples it read, and the
        collapsed rows whose cell had SOME NaN elements (``CELL_NAN_COLUMN`` of
        ``CELL_SIZE_COLUMN``; None when no cell did). An all-NaN or empty cell
        is not among them: it collapses to NaN, which is a missing value of
        its own. The counts are the same arrays' (one reader,
        ``scicanonicalhash._cells``), so they say exactly what the average
        skipped."""
        if self.exploded:
            return self._apply_exploded(frame)
        arrays = cell_arrays(frame[self.measure])
        out = frame.copy()
        out[self.measure] = collapse_cells(arrays, self.statistic)
        counts = [nan_count(a) for a in arrays]
        partial = [i for i, (nan, size) in enumerate(counts) if 0 < nan < size]
        nans = None
        if partial:
            nans = out.iloc[partial].copy()
            nans[CELL_NAN_COLUMN] = [counts[i][0] for i in partial]
            nans[CELL_SIZE_COLUMN] = [counts[i][1] for i in partial]
        return out, len(out), int(sum(size for _, size in counts)), nans

    def _apply_exploded(
        self, frame: pd.DataFrame
    ) -> tuple[pd.DataFrame, int, int, "pd.DataFrame | None"]:
        keys = [c for c in frame.columns if c not in (self.measure, self.index_column)]
        median = self.statistic is Statistic.MEDIAN
        missing = frame[self.measure].isna()
        if not keys:
            value = frame[self.measure].median() if median else frame[self.measure].mean()
            out = pd.DataFrame({self.measure: [value]})
            nan, size = int(missing.sum()), len(frame)
            nans = None
            if 0 < nan < size:
                nans = out.assign(**{CELL_NAN_COLUMN: [nan], CELL_SIZE_COLUMN: [size]})
            return out, 1, len(frame), nans
        grouped = frame.groupby(keys, dropna=False, sort=False)[self.measure]
        out = (grouped.median() if median else grouped.mean()).reset_index()
        # The same groups in the same order (sort=False, dropna=False).
        stats = missing.groupby([frame[k] for k in keys], dropna=False, sort=False).agg(["sum", "size"])
        nan = stats["sum"].to_numpy(dtype=int)
        size = stats["size"].to_numpy(dtype=int)
        partial = np.flatnonzero((nan > 0) & (nan < size))
        nans = None
        if partial.size:
            nans = out.iloc[partial].copy()
            nans[CELL_NAN_COLUMN] = nan[partial]
            nans[CELL_SIZE_COLUMN] = size[partial]
        return out, len(out), len(frame), nans


#: The working column holding each record's category text during the one-hot.
CATEGORY_TEXT_COLUMN = "__category_text"


@dataclass(frozen=True)
class CategoricalRewrite:
    """A text measure rewritten into numbers (``categorical.categorical_step``
    decides every field; ``docs/claude/categorical-measures.md``).

    The text is ``table.category_text`` (a missing value is the level
    ``MISSING_LEVEL``). ``record_filters`` are the spec's filters ON the
    measure, ``(include, exclude)`` by category text, applied to the records
    first. Then, by ``mode``:

    * ``VALUE`` — each value becomes its index in ``levels`` (NaN when absent);
    * ``COUNT`` / ``PROPORTION`` — one row per (record, category of its
      field): ``pairs`` are the (field..., category) rows the plot holds, in
      order, over ``(*fields, level_name)``; the measure is 1 (x ``scale``)
      where the record IS that category, else 0. With one chosen ``level``
      the category column is dropped (a constant factor is no factor).
    """

    measure: str
    mode: CategoricalStat
    levels: tuple[str, ...]
    #: ``"count"`` / ``"%"`` / ``"categories"``: what the figure's numbers are.
    words: str
    record_filters: tuple[tuple[tuple[str, ...] | None, tuple[str, ...] | None], ...] = ()
    level_name: str = "Level"
    fields: tuple[str, ...] = ()
    pairs: tuple[tuple[Any, ...], ...] = ()
    level: str | None = None
    scale: float = 1.0

    def record_mask(self, text: pd.Series) -> pd.Series:
        """Which records the filters on the measure keep."""
        keep = pd.Series(True, index=text.index)
        for include, exclude in self.record_filters:
            if include is not None:
                keep &= text.isin(list(include))
            if exclude is not None:
                keep &= ~text.isin(list(exclude))
        return keep

    def observed(self) -> pd.DataFrame:
        """``pairs`` as the frame the one-hot merges on."""
        return pd.DataFrame(list(self.pairs), columns=[*self.fields, self.level_name])

    def apply(self, frame: pd.DataFrame) -> pd.DataFrame:
        text = category_text(frame[self.measure])
        keep = self.record_mask(text)
        if not bool(keep.all()):
            frame, text = frame[keep], text[keep]
        if self.mode is CategoricalStat.VALUE:
            codes = pd.Categorical(text, categories=list(self.levels)).codes.astype("float64")
            codes[codes < 0] = np.nan
            out = frame.copy()
            out[self.measure] = codes
            return out
        work = frame.assign(**{CATEGORY_TEXT_COLUMN: text.to_numpy()})
        observed = self.observed()
        if self.fields:
            out = work.merge(observed, on=list(self.fields), how="inner", sort=False)
        else:
            out = work.merge(observed, how="cross")
        out[self.measure] = (
            out[CATEGORY_TEXT_COLUMN] == out[self.level_name]
        ).astype("float64") * self.scale
        dropped = [CATEGORY_TEXT_COLUMN, *([self.level_name] if self.level is not None else [])]
        return out.drop(columns=dropped).reset_index(drop=True)


@dataclass(frozen=True)
class CollapseLevels:
    """One pass of the collapse chain (``chain.collapse_passes`` plans them):
    the measures reduced by ``how`` over ``dropped``, grouping on every other
    of ``factors`` still in the frame, plus a 1-D measure's ``index_column``
    and any ``carry`` column (one the caller composed from kept factors, so
    it is constant within each group). Missing levels are groups like any
    other (``dropna=False``) and groups keep their order of appearance.

    ``how`` is ``"mean"`` (the nested, unweighted mean), or for a text
    measure ``"sum"`` (a count) / ``"mean"`` of 0/100 indicators (a %).
    A pass none of whose keys is in the frame does nothing.
    """

    dropped: tuple[str, ...]
    factors: tuple[str, ...]
    measures: tuple[str, ...]
    how: str = "mean"
    index_column: str | None = None
    carry: tuple[str, ...] = ()

    def keep_among(self, columns: "list[str] | pd.Index") -> list[str]:
        """The columns a pass groups on, among ``columns``."""
        present = list(columns)
        keep = [name for name in self.factors if name in present and name not in self.dropped]
        if self.index_column and self.index_column in present and self.index_column not in keep:
            keep.append(self.index_column)
        keep.extend(c for c in self.carry if c in present and c not in keep)
        return keep

    def applies_to(self, columns: "list[str] | pd.Index") -> bool:
        """Whether any key of this pass is in ``columns`` (else a no-op)."""
        present = list(columns)
        return any(key in present for key in self.dropped)

    def apply(self, frame: pd.DataFrame) -> pd.DataFrame:
        if not self.applies_to(frame.columns):
            return frame
        keep = self.keep_among(frame.columns)
        measures = [m for m in self.measures if m in frame.columns]
        if keep:
            return (
                frame.groupby(keep, dropna=False, sort=False)[measures]
                .agg(self.how)
                .reset_index()
            )
        # Everything collapses to a single value.
        return frame[measures].agg(self.how).to_frame().T


#: A step type. ``compare.ComparisonPlan`` is the comparison step: planned per
#: figure (pairing depends on the figure's sample), applied by
#: ``compare.compare_sample`` and printed by ``reduction_code.emit_compare``.
ReductionStep = Union[
    LocationMask,
    ValueFilter,
    MatchKeys,
    CollapseCells,
    CategoricalRewrite,
    ComparisonPlan,
    CollapseLevels,
]


@dataclass(frozen=True)
class ReductionPlan:
    """The ordered steps a figure's rows went through."""

    steps: tuple[ReductionStep, ...] = ()

    def of_type(self, kind: type) -> list[Any]:
        """The steps of one type, in order."""
        return [step for step in self.steps if isinstance(step, kind)]


@takes_compiled
def filter_steps(spec: PlotSpec, skip_columns: "frozenset[str]" = frozenset()) -> ReductionPlan:
    """The filtering half of the reduction: the location mask (when it is not
    inert), then one :class:`ValueFilter` per ``spec.filters`` entry whose
    column is not in ``skip_columns`` (codegen skips a filter on a text
    measure, which its categorical block already applied), then one
    :class:`MatchKeys` per ``spec.key_matches`` pair."""
    steps: list[ReductionStep] = []
    if spec.location_filter.prefixes() or spec.location_filter.excluded():
        steps.append(LocationMask(spec.location_filter))
    steps.extend(
        ValueFilter.of(flt) for flt in spec.filters if flt.column not in skip_columns
    )
    steps.extend(
        MatchKeys.of(pair) for pair in (getattr(spec, "key_matches", None) or [])
    )
    return ReductionPlan(tuple(steps))


def only_where(spec: PlotSpec, display: "Callable[[str], str]" = str) -> list[str]:
    """What a figure's caption says after "Only where": every ``where=`` in
    effect, in the user's words. THE one list of them.

    - the unnamed ones (``spec.key_matches``): ``MuscleSide = SegmentedEMG.side``;
    - the NAMED ones: a filter on a comparison key
      (``DerivedKey.compare_with``), which reads ``IpsiContra = Ipsi``. A
      named ``where=`` is exactly that pair of things, a comparison key and
      an ordinary filter on its level, so nothing else stores it
      (plan-named-where-filters, 2026-12-13).
    """
    steps = filter_steps(spec)
    said = [pair.text_as(display) for pair in steps.of_type(MatchKeys)]
    # The plot's own keys: a compiled spec keeps them on the spec it was
    # compiled from (comparison keys are a plot's own only).
    stored = getattr(spec, "source", None) or spec
    keys = getattr(stored, "derived_keys", None) or {}
    for step in steps.of_type(ValueFilter):
        definition = keys.get(step.column)
        if definition is None or not getattr(definition, "is_comparison", False):
            continue
        # A layer's own filter (``Layer.where``) says which layer.
        on = f"{', '.join(step.layers)}: " if step.layers else ""
        if step.include is not None:
            said.append(f"{on}{step.column} = {' or '.join(step.include) or 'nothing'}")
        elif step.exclude:
            said.append(f"{on}{step.column} \u2260 {' or '.join(step.exclude)}")
    if said:
        Log.debug("[where] only where: %s", said, layer=LAYER)
    return said


def _texts(values: "list[Any] | None") -> "tuple[str, ...] | None":
    return None if values is None else tuple(sorted({str(v) for v in values}))
