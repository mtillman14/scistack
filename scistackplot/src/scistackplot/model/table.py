"""
``LongTable`` — a long-format DataFrame plus the column roles a plot needs.

Every source (CSV, DataFrame, scidb) hands the rest of the package one of
these. It answers three questions the raw DataFrame cannot: which columns are
*factors* (categorical things you can slice by), which are *measures* (the
numbers being plotted), and — critically — **what order each factor's levels
go in**.

That last one is not cosmetic. Schema keys like ``"01"`` are strings by project
rule, and pandas' default lexicographic ordering renders them as
``"1", "10", "2"`` on a categorical axis: visibly wrong, and wrong in a way
that looks like a data problem rather than a plotting problem. Sources that
know better (scidb knows its declared ``schema_key_types``) supply
``level_order`` explicitly; everything else falls back to the natural-sort
heuristic below.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable

import pandas as pd
from scistacklog import Log

from .shape import NUMERIC_SHAPES, Shape, classify_column, is_plottable
from .spec import Alias
from ..reduce.temporal import has_temporal_values, is_temporal_column, level_labels

_NUM_CHUNK = re.compile(r"(\d+)")

#: Prefix marking a factor as a **code-version** axis (``Code:bandpass_filter``)
#: rather than an experimental condition.
#:
#: Defined here, in the rendering layer, even though only the scidb-backed source
#: currently produces such factors: the distinction is about how a factor should
#: be *presented and defaulted* — a code axis is usually pinned to current, a
#: condition is usually faceted — and that is this layer's concern. Sources
#: conform to the convention rather than each inventing their own
#: (``scistackplotdb.VERSION_FACTOR_PREFIX`` is this constant).
CODE_FACTOR_PREFIX = "Code:"

#: Prefix marking a factor as a **run-options** axis (``Run:loadGaitRiteOneFile``)
#: — which ``for_each`` flags (``distribute``/``as_table``) the named function
#: ran under to produce these rows. The third kind of variant axis after branch
#: params and code versions, and presented like a code axis: it belongs to the
#: function, it is usually pinned to current, and it is answered by the
#: source's latest flag. Levels are scidb's ``run_options_label`` strings
#: (``distribute=true``); no ordinal, because the options have no version order.
RUN_FACTOR_PREFIX = "Run:"

#: Level given to rows a joined factor variable has no value for — a subject
#: who is not in the demographics sheet, say.
#:
#: Dropping those rows instead would remove data from the figure to answer a
#: question about grouping, and silently: the figure would simply hold fewer
#: subjects than the database does, with nothing on screen saying so. An
#: explicit level is visible, takes a role like any other level, and can be
#: filtered out deliberately in one click. Named here because naming is
#: presentation, even though only the scidb-backed source produces it.
MISSING_LEVEL = "(missing)"


def natural_sort_key(value: Any) -> tuple:
    """
    Sort key that orders embedded digit runs numerically.

    ``"1", "2", "10"`` and ``"s01", "s02", "s10"`` both come out right, while
    non-numeric values still sort stably. Digit runs compare as (0, int) and
    text as (1, str) so the two never compare against each other.
    """
    text = "" if value is None else str(value)
    parts: list[tuple[int, Any]] = []
    for chunk in _NUM_CHUNK.split(text):
        if not chunk:
            continue
        if chunk.isdigit():
            parts.append((0, int(chunk)))
        else:
            parts.append((1, chunk))
    return tuple(parts)


def category_text(values: pd.Series) -> pd.Series:
    """A text measure's cells as the text its categories are named by.

    THE conversion (one owner): ``categorical`` one-hots and codes these,
    :func:`category_levels` orders them, and codegen emits exactly these two
    calls. A missing value is the level :data:`MISSING_LEVEL` — counted and
    drawn like any other category, never dropped (a record whose outcome was
    not recorded is still a record). ``True`` reads ``"True"``.
    """
    return values.astype(object).where(values.notna(), MISSING_LEVEL).astype(str)


def category_levels(values: pd.Series, declared: Iterable[str] = ()) -> list[str]:
    """A text measure's categories in display order: ``declared`` first (a
    source's level order), then the rest by natural sort, MISSING_LEVEL last.
    ``values`` are :func:`category_text` already."""
    found = list(dict.fromkeys(values.tolist()))
    declared = [str(level) for level in declared]
    present = set(found)
    ordered = [level for level in declared if level in present and level != MISSING_LEVEL]
    rest = sorted(
        (level for level in found if level not in set(ordered) and level != MISSING_LEVEL),
        key=natural_sort_key,
    )
    return [*ordered, *rest, *([MISSING_LEVEL] if MISSING_LEVEL in present else [])]


@dataclass
class FactorInfo:
    name: str
    levels: list[Any]
    #: True when this factor came from pipeline branch params rather than the
    #: dataset schema. The GUI marks these; pooling them means assigning
    #: 'aggregate' or 'free' deliberately, which ``roles.validate`` allows only
    #: when the spec says so rather than by defaulting.
    is_variant: bool = False
    #: True when this factor's levels are the measure's own FIELDS (the keys of
    #: a dict/struct variable, melted into long format) rather than an
    #: experimental condition. Defaults to one subplot per level, because the
    #: fields of a struct are parallel quantities — 13 muscles overplotted on
    #: one axis is not a figure anyone wanted.
    is_field: bool = False
    #: A field factor whose records do not all have every field: the rows of a
    #: field a record does not have are not in the frame, and generated code,
    #: which melts the frame itself, leaves them out too.
    partial: bool = False
    label: str | None = None
    #: Where a variant factor came from, when the source can say:
    #: ``{"kind": "code"|"param", "function": ..., "param": ...}``.
    #:
    #: Carried so a consumer never has to parse the column name. ``Code:bandpass``
    #: and ``bandpass.low_hz`` are scidb's namespacing conventions, and a GUI (or
    #: any other caller) reconstructing the producing function by splitting on
    #: ``":"`` and ``"."`` would be re-implementing them one layer away from
    #: where they are defined — the first place to break when they change.
    origin: dict[str, Any] | None = None
    #: **How many schema keys pin one value of this factor**, or None when the
    #: question does not apply.
    #:
    #: A schema key is pinned by itself and everything above it, so ``subject``
    #: is 1 and ``session`` is 2. A variable joined in as a factor is pinned by
    #: the keys it is recorded at, so a subject-level ``Demographics`` column is
    #: also 1. A variant axis has no depth: it is not a place in the hierarchy.
    #: A key derived from another (``reduce.derived_keys``) sits just above
    #: its source, ``source depth - 0.5``, because every source level
    #: belongs to exactly one derived level; hence ``float``.
    #:
    #: One use, and it is the reason the two cases had to end up on the same
    #: scale: it orders the grouping layers (:meth:`PlotSpec.ordered_groups`)
    #: and the collapse chain (``roles.collapse_order``).
    #: "One cluster per intervention group, one bar per session inside it" is
    #: the data's own nesting read outward-in, and deriving it beats making the
    #: user press ↑ every time — which is what the plain append did, always
    #: putting the newest layer innermost.
    depth: int | float | None = None
    #: On a derived key (``reduce.derived_keys``, the only setter): the
    #: factor it was read from, a field factor (column names) or a key.
    derived_from: str | None = None
    #: On a COMPARISON key (``DerivedKey.compare_with``): the key its
    #: ``derived_from`` is compared with. Such a key is crossed with both
    #: (a cycle has an "equal" column and a "differ" one), so it nests
    #: innermost, and the rail moves it to the front of the key order when
    #: it is picked as the figure level, as it does a column-name key.
    compared_with: str | None = None
    #: On a datetime factor: ``{identity label: the Timestamp it names}``
    #: (``temporal.level_labels``). The column holds the labels; this keeps
    #: what they stand for, so "Convert to <zone>" can say how each reads.
    temporal_values: dict[str, Any] | None = None
    #: The strftime the labels were written with (their precision).
    temporal_format: str | None = None

    @property
    def display(self) -> str:
        return self.label or self.name

    @property
    def temporal(self) -> bool:
        return self.temporal_values is not None


@dataclass
class MeasureInfo:
    name: str
    shape: Shape
    label: str | None = None
    #: For 1-D measures whose arrays have already been exploded into rows.
    exploded: bool = False
    #: A datetime measure (shape SCALAR). ``temporal.apply_temporal`` turns
    #: its values into wall-clock ms; the flag stays, so capability,
    #: validation and the renderers know the axis is time.
    temporal: bool = False
    #: A text measure's categories, in display order (the source's level
    #: order, else natural sort; MISSING_LEVEL last). Empty for a numeric
    #: measure. Read by `categorical` (one-hot levels, category positions),
    #: the renderers (category tick text) and codegen, never re-sorted.
    levels: list[str] = field(default_factory=list)
    #: Set by `categorical.apply_categorical` once the text has been rewritten
    #: into numbers: what the numbers are (a `spec.CategoricalStat`). None on
    #: a raw text measure and on every numeric one. Typed loosely to keep
    #: `table` below `spec` in the import graph.
    categorical: Any = None
    #: The schema keys this variable's records name, outermost first
    #: (``["subject", "session", "trial"]``): where the variable LIVES. Its
    #: level is the deepest of them (``LongTable.measure_level``). Empty for a
    #: source with no hierarchy (a CSV), which is the honest answer. Not
    #: ``levels``: that is a text measure's categories.
    keys: list[str] = field(default_factory=list)
    #: The variable's declared unit (the project's ``[units]`` table), or None
    #: when undeclared. Compared when two layers share a panel axis
    #: (``capability.panel_conflicts``); None is "unknown", never a mismatch.
    unit: str | None = None

    @property
    def display(self) -> str:
        return self.label or self.name


@dataclass
class LongTable:
    """A long-format table with declared column roles."""

    frame: pd.DataFrame
    factors: list[FactorInfo] = field(default_factory=list)
    measures: list[MeasureInfo] = field(default_factory=list)
    #: Within-observation axis for 1-D data (time, frame, percent). Present as
    #: a column only after the measure has been exploded.
    index_column: str | None = None
    name: str | None = None
    #: A variant selection the SOURCE recommends, or None if it has no opinion.
    #: Sources that can tell which rows are current say so here, and
    #: ``default_spec`` opens on it as the first named variant; the user is free
    #: to rename it, narrow it, or delete the row.
    #:
    #: The point is to keep "which rows are current" with the layer that knows
    #: — a scidb variable whose function was edited holds records from both the
    #: old and the new code, and only scidb can say which is which. A CSV has
    #: no such notion and leaves this None.
    default_pin: dict[str, Any] | None = None
    #: The dataset's schema keys that this table carries, **outermost first**
    #: (``["subject", "session", "trial"]``). Empty for sources with no
    #: hierarchy, which is the honest answer for a CSV.
    #:
    #: Two things need it and neither can derive it from the frame. Depth:
    #: each key's place in the hierarchy (``FactorInfo.depth``) is derived from
    #: this list, and it is what puts ``trial`` inside ``subject`` in the
    #: collapse chain and the default grouping. And ordering: a fan-out has to
    #: run subject-major so that stepping past the last trial of subject 1
    #: rolls over to subject 2's first trial.
    schema_levels: list[str] = field(default_factory=list)
    #: Name of the per-row "my whole code chain is the newest at my own schema
    #: location" flag, when the source attaches one (scidb's ``CodeIsLatest``).
    #:
    #: Needed by name because ``"latest"`` in a variant selection resolves
    #: through it, and it is emphatically **not** the same thing as "the highest
    #: version ordinal": it is per schema location, so a subject never re-run
    #: under the newest code still contributes its own newest record instead of
    #: silently leaving the figure.
    latest_column: str | None = None
    #: Locations the dataset HAS (schema-key columns, values as text) where
    #: this table's variable has no record (`scidb.provenance.inventory.absent_locations`,
    #: attached by a database source). The "No record" reason of a figure's
    #: "Not plotted" list (`omissions`); None when the source cannot tell.
    absent: "pd.DataFrame | None" = None
    #: Records whose 1-D cell was averaged over FEWER elements than it holds
    #: (some, not all, NaN), set by the cell collapse (`cell.apply_cell_collapse`):
    #: the collapsed rows plus ``reduction.CELL_NAN_COLUMN`` / ``CELL_SIZE_COLUMN``.
    #: A side frame, like ``absent``, so it never becomes a grouping column of
    #: the collapse chain. The "NaN elements" reason of a scalar figure's
    #: "Not plotted" list (`omissions.cell_nans`); None when no cell was partial.
    cell_nans: "pd.DataFrame | None" = None
    #: How the per-sample reductions a plot needs should be performed — y
    #: extents, exploding a 1-D measure, striding for transport, averaging
    #: matrices. None means the pandas reference (``reducer.PandasReducer``).
    #:
    #: Set by the source that built the table, like ``default_pin`` and
    #: ``latest_column`` above: it is a fact about where the data lives, not
    #: about the data. A scidb-backed table can hand these operations to DuckDB,
    #: which performs them in one columnar pass; an in-memory table cannot, and
    #: says so by leaving this None. Typed loosely to keep ``table`` below
    #: ``reducer`` in the import graph; see ``reducer.Reducer`` for the contract.
    reducer: Any = None
    #: Where the PROJECT's display aliases come from: a zero-argument callable
    #: returning ``{thing: {"name": …, "levels": {…}}}`` (the plain form
    #: ``scifor.project.aliases`` produces), or None for a source with no project.
    #:
    #: A reader, not a snapshot, for two reasons. The aliases are live — an
    #: edit to scistack.toml must reach the next figure — while this table is
    #: cached by its source and must NOT be rebuilt for a display change.
    #: And the plan cache keys on this table's identity (``reduce``), so
    #: handing out a fresh copy per alias edit would re-reduce the data for
    #: a change of text. Read through :meth:`project_aliases`.
    aliases_source: Any = None

    def project_aliases(self) -> dict[str, Alias]:
        """The project layer of display aliases, read now. ``{}`` when the
        source has none or the read fails (a figure never fails over text)."""
        if self.aliases_source is None:
            return {}
        try:
            raw = self.aliases_source() or {}
            return {str(thing): Alias.from_dict(entry) for thing, entry in raw.items()}
        except Exception as exc:
            Log.warn(
                "project aliases unavailable (%s) — figures show raw names",
                exc,
                layer="scistackplot",
            )
            return {}

    #: Where the PROJECT's mark colours come from: a zero-argument callable
    #: returning the plain form ``scifor.project.colors`` produces (``"default"`` ->
    #: colour text, ``thing`` -> ``{level: colour text}``), or None. A reader,
    #: not a snapshot, for the reasons :attr:`aliases_source` gives. Read
    #: through :meth:`project_colors`.
    #: Where the PROJECT's variable units come from: a zero-argument callable
    #: returning ``{variable: unit text}`` (``scifor.project.units``), or None.
    #: A reader, like :attr:`colors_source`. Read through :meth:`unit_of`.
    units_source: Any = None

    def unit_of(self, variable: str) -> str | None:
        """The declared unit of *variable*, or None ("unit unknown"). The
        measure's own ``MeasureInfo.unit`` wins; then the project's
        ``[units]``. Never raises: a figure never fails over a unit."""
        if variable in self.measure_names and self.measure(variable).unit:
            return self.measure(variable).unit
        if self.units_source is None:
            return None
        try:
            return (self.units_source() or {}).get(variable)
        except Exception as exc:
            Log.warn("project units unavailable (%s) — treated as unknown", exc, layer="scistackplot")
            return None

    colors_source: Any = None
    #: ``{layer name: [reason, …]}`` from ``reduce.layers.build_layer_table``:
    #: a layer left out of the stack, or locations it could not draw ("bandpass
    #: v3: 2 location(s) were never run at it"). Empty for one variable's table.
    layer_notes: dict[str, list[str]] = field(default_factory=dict)
    #: ``{layer name: {slot name: {variant column: level}}}``: the variant each
    #: slot RESOLVED to when loaded (``variants.slot_selection``: "latest" as
    #: the ordinal it was). Empty for one variable's table.
    layer_selections: dict[str, dict[str, dict[str, str]]] = field(default_factory=dict)
    #: The OTHER reduction groups' stacked tables, in group order
    #: (``compiled.reduction_groups``; ``reduce.compose`` overlays them).
    #: This table is the lead group's. Empty for a plot of one group. Its
    #: ``layer_notes`` / ``layer_selections`` already cover every group.
    overlays: list["LongTable"] = field(default_factory=list)

    def project_colors(self) -> tuple[str | None, dict[str, dict[str, str]]]:
        """The project layer of mark colours, read now: ``(default, {thing:
        {level: colour text}})``. Colour TEXT — ``colors.merge`` parses it.
        Empty when the source has none or the read fails (a figure never fails
        over a colour). A string value is the setting, a table a thing — the
        type rule of ``scifor.project.colors``."""
        if self.colors_source is None:
            return None, {}
        try:
            raw = self.colors_source() or {}
            default = raw.get("default")
            levels = {
                str(thing): {str(level): colour for level, colour in entry.items()}
                for thing, entry in raw.items()
                if isinstance(entry, dict)
            }
            return (default if isinstance(default, str) else None), levels
        except Exception as exc:
            Log.warn(
                "project colours unavailable (%s) — figures use the palette",
                exc,
                layer="scistackplot",
            )
            return None, {}

    # ---- lookups ---------------------------------------------------------

    @property
    def factor_names(self) -> list[str]:
        return [f.name for f in self.factors]

    @property
    def measure_names(self) -> list[str]:
        return [m.name for m in self.measures]

    def factor(self, name: str) -> FactorInfo:
        for f in self.factors:
            if f.name == name:
                return f
        raise KeyError(f"No factor named {name!r}. Factors: {self.factor_names}")

    def measure(self, name: str) -> MeasureInfo:
        for m in self.measures:
            if m.name == name:
                return m
        raise KeyError(f"No measure named {name!r}. Measures: {self.measure_names}")

    def has_factor(self, name: str) -> bool:
        return any(f.name == name for f in self.factors)

    def display_of(self, name: str) -> str:
        """What the key ``name`` is CALLED wherever a person reads it: a
        joined column as ``Variable.column`` (``FactorInfo.label``, set once
        where the column is joined: ``sources.base.with_grouping_labels``),
        any other key as itself. The name itself for something this table
        does not have. Identity never changes: roles, key order and filters
        all keep the raw name."""
        for f in self.factors:
            if f.name == name:
                return f.display
        return name

    @property
    def key_labels(self) -> dict[str, str]:
        """``{factor: display}`` for the factors that read differently from
        their name (:meth:`display_of`); a consumer falls back to the name."""
        return {f.name: f.display for f in self.factors if f.display != f.name}

    def is_schema_key(self, name: str) -> bool:
        """Whether this factor is a dataset schema key rather than a variant,
        a struct field, or anything else a source synthesized."""
        return name in self.schema_levels

    def shape_of(self, measure: str) -> Shape:
        return self.measure(measure).shape

    def measure_level(self, measure: str) -> str | None:
        """The deepest schema key ``measure``'s records name: its LEVEL.

        A trial-level variable is ``"trial"``, a subject-level one
        ``"subject"``. None when the table has no hierarchy (a CSV). The one
        owner of "which level is this variable at" (plan-plot-studio-layers-
        and-levels, Stage 2): the plot level, the mark rule and axis lines
        read it here.
        """
        keys = self.measure(measure).keys
        if not keys:
            return None
        depths = self.factor_depths
        return max(keys, key=lambda key: (depths.get(key, 0), keys.index(key)))

    @property
    def factor_depths(self) -> dict[str, int | float]:
        """``{factor: depth}`` for every factor that has one — the sort key a
        nested x axis nests by (:attr:`FactorInfo.depth`)."""
        return {f.name: f.depth for f in self.factors if f.depth is not None}

    @property
    def variant_factors(self) -> list[FactorInfo]:
        return [f for f in self.factors if f.is_variant]

    @property
    def field_factors(self) -> list[FactorInfo]:
        return [f for f in self.factors if f.is_field]

    # ---- construction ----------------------------------------------------

    @classmethod
    def from_frame(
        cls,
        frame: pd.DataFrame,
        *,
        factors: Iterable[str] | None = None,
        measures: Iterable[str] | None = None,
        level_order: dict[str, list[Any]] | None = None,
        variant_factors: Iterable[str] = (),
        field_factors: Iterable[str] = (),
        index_column: str | None = None,
        name: str | None = None,
        default_pin: dict[str, Any] | None = None,
        latest_column: str | None = None,
        factor_origins: dict[str, dict] | None = None,
        factor_depths: dict[str, int] | None = None,
        schema_levels: Iterable[str] = (),
        measure_labels: dict[str, str] | None = None,
        measure_keys: dict[str, list[str]] | None = None,
        measure_units: dict[str, str] | None = None,
    ) -> "LongTable":
        """
        Build a LongTable, inferring column roles when they aren't given.

        Inference mirrors the R proof of concept's ``getFactorColNames``, but
        on shape rather than on R's ``is.factor``: a column that classifies as
        SCALAR or SERIES_1D is a measure, anything else is a factor. Callers
        that know better (every scidb-backed caller does) should pass explicit
        lists — inference is for the standalone CSV path.
        """
        level_order = dict(level_order or {})
        variant_set = set(variant_factors)
        field_set = set(field_factors)

        if factors is None or measures is None:
            inferred_measures: list[str] = []
            inferred_factors: list[str] = []
            for column in frame.columns:
                if column == index_column:
                    continue
                shape = classify_column(frame[column])
                # A datetime column is a measure like a number (user,
                # 2026-10-22); it can still be named a factor explicitly.
                if shape in NUMERIC_SHAPES or (
                    is_temporal_column(frame[column])
                ):
                    inferred_measures.append(column)
                else:
                    inferred_factors.append(column)
            factors = list(factors) if factors is not None else inferred_factors
            measures = list(measures) if measures is not None else inferred_measures

        # A schema key's depth is its place in the hierarchy, derived rather
        # than supplied — the list is right here and a source repeating it in
        # `factor_depths` would be a second copy that can disagree. Only keys
        # the frame actually carries count, for the same reason `schema_levels`
        # is filtered below: a variable saved at subject level has no `trial`.
        present_levels = [key for key in schema_levels if key in frame.columns]
        depths = {key: index + 1 for index, key in enumerate(present_levels)}
        # A joined factor variable's depth comes from the source, which knows
        # what schema levels it was recorded at. It wins where both are known,
        # since a grouping column named after a schema key is the source's call.
        depths.update(factor_depths or {})

        factor_infos = []
        copied = False
        for column in factors:
            temporal = None
            values = frame[column] if column in frame.columns else None
            # A source names a missing grouping value MISSING_LEVEL (scidb's
            # `_as_levels`); it is a level, never a datetime.
            named_missing = (
                values.map(lambda v: isinstance(v, str) and v == MISSING_LEVEL)
                if values is not None and values.dtype == object
                and has_temporal_values(values, skip=(MISSING_LEVEL,))
                else None
            )
            if named_missing is not None and named_missing.any():
                values = values.mask(named_missing)
            if values is not None and is_temporal_column(values):
                # A datetime factor: its values become their identity labels
                # HERE, once, for every source (temporal.level_labels), so every
                # later `astype(str)`, filter and alias sees text that says
                # what it means — ordered by time, not as text.
                temporal = level_labels(values)
                if not copied:
                    frame = frame.copy()
                    copied = True
                labels = list(temporal.labels)
                has_named = named_missing is not None and bool(named_missing.any())
                if has_named:
                    labels = [
                        MISSING_LEVEL if flag else label
                        for label, flag in zip(labels, named_missing.tolist(), strict=True)
                    ]
                frame[column] = pd.Series(labels, index=frame.index, dtype=object)
                levels = [*temporal.order, *([MISSING_LEVEL] if has_named else [])]
                Log.debug(
                    "from_frame: datetime factor %r -> %d level(s) in time order (%s)",
                    column, len(levels), temporal.strftime, layer="scistackplot",
                )
            elif column in level_order:
                levels = list(level_order[column])
            else:
                levels = sorted(
                    frame[column].dropna().unique().tolist(), key=natural_sort_key
                )
            factor_infos.append(
                FactorInfo(
                    name=column,
                    levels=levels,
                    is_variant=column in variant_set,
                    is_field=column in field_set,
                    origin=(factor_origins or {}).get(column),
                    depth=depths.get(column),
                    temporal_values=temporal.values if temporal else None,
                    temporal_format=temporal.strftime if temporal else None,
                )
            )

        measure_infos = []
        for column in measures:
            temporal_measure = column in frame.columns and is_temporal_column(frame[column])
            # A datetime is one value per row: scalar, by the same rules as a
            # number (temporal.apply_temporal makes it one).
            shape = Shape.SCALAR if temporal_measure else classify_column(frame[column])
            measure_infos.append(
                MeasureInfo(
                    name=column,
                    shape=shape,
                    # A text measure's categories, ordered once here — the
                    # source's order when it declares one (`level_order`).
                    levels=(
                        category_levels(
                            category_text(frame[column]), level_order.get(column, ())
                        )
                        if shape is Shape.CATEGORICAL
                        else []
                    ),
                    # A stacked table's value column is named after the primary
                    # variable but holds several; the label is how the axis says
                    # so without the column name lying about what is in it.
                    label=(measure_labels or {}).get(column),
                    temporal=temporal_measure,
                    # Where the variable lives. A source that knows (scidb)
                    # says so; otherwise every schema key this table carries,
                    # which is right for one variable and for a stack (stacking
                    # requires the same schema level).
                    keys=list((measure_keys or {}).get(column, present_levels)),
                    unit=(measure_units or {}).get(column) or None,
                )
            )

        return cls(
            frame=frame,
            factors=factor_infos,
            measures=measure_infos,
            index_column=index_column,
            name=name,
            # A pin naming a column that isn't here would filter every row away
            # on the first render — drop it rather than produce an empty figure.
            default_pin={
                key: value
                for key, value in (default_pin or {}).items()
                if key in frame.columns
            }
            or None,
            latest_column=latest_column if latest_column in frame.columns else None,
            # Only keys this table actually carries: a variable saved at subject
            # level has no `trial` column, and an ancestor list naming one would
            # promote a factor that cannot be grouped by.
            schema_levels=[key for key in schema_levels if key in frame.columns],
        )

    def describe(self) -> dict:
        """JSON-serializable summary — what the GUI needs to build its controls."""
        return {
            "name": self.name,
            "row_count": int(len(self.frame)),
            "index_column": self.index_column,
            "factors": [
                {
                    "name": f.name,
                    "display": f.display,
                    "levels": [_jsonable(v) for v in f.levels],
                    "level_count": len(f.levels),
                    "is_variant": f.is_variant,
                    "is_field": f.is_field,
                    # A dataset schema key rather than a variant, a struct
                    # field, or anything else a source synthesized. Reported
                    # rather than left to the consumer to work out by
                    # intersecting two lists — which is policy, and policy
                    # lives here (CLAUDE.md NOTE 3).
                    "is_schema_key": self.is_schema_key(f.name),
                    "origin": f.origin,
                    # How many schema keys pin one of its values — the sort key
                    # for a nested x axis. Published so the panel orders a
                    # newly added layer by the SAME number the figure does,
                    # rather than deciding for itself what "outer" means.
                    "depth": f.depth,
                    # A derived key's source (`reduce.derived_keys`).
                    "derived_from": f.derived_from,
                    "compared_with": f.compared_with,
                    # A datetime factor (identity labels in time order); the
                    # panel shows the Time zone control when one is in play.
                    "temporal": f.temporal,
                }
                for f in self.factors
            ],
            "measures": [
                {
                    "name": m.name,
                    "display": m.display,
                    "shape": str(m.shape),
                    "exploded": m.exploded,
                    "temporal": m.temporal,
                    "plottable": is_plottable(m.shape),
                    # A text measure's categories (the Categories rail's
                    # "one level" dropdown); empty for a numeric one.
                    "levels": [str(level) for level in m.levels],
                }
                for m in self.measures
            ],
        }


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)
