"""
``resolve(spec, table)`` — turn a spec plus data into renderer-ready panels.

Everything semantic happens here: filtering, variant handling, exploding 1-D
measures, the collapse chain, fanning out ITERATE factors into separate
figures, faceting, and summarizing the sample into a statistic with an error
band. Renderers below this line only translate.

Two reductions are easy to confuse, so they are named apart deliberately
(docs/claude/grouping-and-collapse.md):

* **The collapse chain (roles)** averages COLLAPSE factors away, deepest
  first — "trial within subject, then subject" — and removes them from the
  data. The LAST collapsed key is the **sample**: its levels are what is left
  at each mark. ``roles.collapse_steps`` owns the order; ``_collapse_levels``
  runs it.
* **Summarizing (a plot kind)** turns the sample rows at each mark into a
  centre and an error band. This is what BAR and BAND do. Box and violin draw
  the sample rows as a distribution; scatter and strip draw one point per
  sample row; line and spaghetti one polyline per sample level. No kind
  averages the sample further (schema-level parity, 2026-09-19).

You can have either, both, or neither: a bar with nothing collapsed is a bar
of single values with no error bar.
"""

from __future__ import annotations
from ..model.boundary import takes_compiled

import json
import threading
from dataclasses import dataclass, field, replace
from typing import Any, Iterable

import numpy as np
import pandas as pd
from scistacklog import Log

from ..text.framesize import format_extent, frame_extent
from .numeric import coerce_numeric
from .resolved import (
    COLOR,
    DASH,
    DASH_CYCLE,
    GRID_COLUMN_FACTOR,
    GRID_COLUMNS,
    GRID_ROW_FACTOR,
    GRID_ROWS,
    SAMPLE_COLOR,
    SAMPLE_LINE,
    RUN,
    SERIES,
    UNLABELLED_X,
    X,
    Y,
    Y_HIGH,
    Y_LOW,
    Z,
)
from ..text.aliases import DisplayText, check_distinct, display_text, labelable, log_summary
from ..text.colors import MarkColors, mark_colors
from ..text.colors import log_summary as log_colors
from .resolved import LAYER_ID, Encoding, Labels, Panel, ResolvedPlot
from ..model.roles import (
    CollapseSteps,
    OverlaySteps,
    RoleError,
    CONTINUOUS_LOG_REASON,
    collapse_steps,
    complete_roles,
    continuous_log_inert,
    drop_unknown_roles,
    fanout_keys,
    grid_layers,
    grouping_layers,
    overlay_color,
    overlay_join,
    overlay_steps,
    overlay_unavailable,
    overlay_is_rug,
    spaghetti_sample_repeats,
    validate,
)
from ..model.shape import Shape
from ..model.spec import (
    Matcher,
    PlotKind,
    PlotSpec,
    Role,
    SUMMARY_KINDS,
    UNIVARIATE_KINDS,
    Statistic,
    grid_shape_for,
    value_spellings,
)
from ..model.role_labels import role_caption
from ..model.table import LongTable, natural_sort_key
from ..text.xaxis import LEAF_SEPARATOR, XPlan, plan_x_axis
from .spaghetti import overlay_offsets, series_offsets
from .reducer import reducer_for
from .reduction import MatchKeys, ReductionPlan, ValueFilter, filter_steps
from .diffbars import figure_has_bars, log_figure as log_difference_bars
from .compare import (
    ComparisonPlan,
    apply as apply_comparison,
    compare_sample,
    comparison_meta,
    comparison_title,
    plan_comparison,
)
from .panels import override_for, panel_key_text, unmatched
from .ylimits import ExtentMode, eligible_scope, limits_for, panel_factors, spread_bounds
from .cell import (
    all_nan_warning,
    apply_cell_collapse,
    cell_collapse_note,
    cell_collapses,
    collapse_step,
)
from .categorical import (
    CATEGORICAL_KINDS,
    apply_categorical,
    categorical_mode,
    categorical_step,
    pooled_reduction,
)
from .chain import collapse_passes
from .temporal import LOG_REASON, apply_temporal, apply_temporal_x
from ..model.compiled import LAYER_FACTOR
from .panel_assignment import with_panels

LAYER = "scistackplot"

#: Default index column name created when a 1-D measure is exploded.
DEFAULT_INDEX_COLUMN = "index"

#: Joins the factor values identifying one polyline (``__series``). Only ever
#: built and compared, never parsed. Two levels whose text contains it can
#: compose to the same key and be drawn as one line — inherited from the join
#: this replaced, and not something a separator choice can rule out.
SERIES_SEPARATOR = " | "

#: How a missing factor value appears in a composed key. It needs SOME text:
#: a row whose subject is null is still a row, and the alternative — pandas 3's
#: `astype(str)` preserving NA — is a TypeError in the middle of a figure.
MISSING_LEVEL_TEXT = "nan"

#: Rows per figure above which the GUI path downsamples before serializing.
#: 1-D data over hundreds of trials is megabytes, and it crosses the webview
#: boundary on every interaction. Export never downsamples (max_points=None).
MAX_TRANSPORT_POINTS = 20_000

#: Spec fields that change how a figure LOOKS but not what data goes into it.
#: Excluded from the plan cache key, which is the whole reason the cache pays
#: off: these are the controls a user drags, and none of them should re-filter,
#: re-fold variants or re-group anything.
#:
#: Everything else is included by omission, on purpose. A field added to
#: ``PlotSpec`` later lands in the key automatically, so the worst a forgotten
#: update can do is miss the cache — never serve a plan built for a different
#: question.
#:
#: ``y_axis`` is deliberately NOT here: the plan carries the fan-out's computed
#: y limits (``_Plan.y_limits``), so a changed scope has to build a new one. It
#: is a checkbox and two boxes rather than a dragged slider, so the re-plan is
#: per click, not per frame.
#:
#: ``panel_overrides`` IS here, although it sets limits: an override is applied
#: per panel in ``_build_figure`` (``ylimits.limits_for``) on top of the plan's
#: computed ranges, and never changes those ranges — so a typed per-panel Max
#: re-renders and never re-plans.
#:
#: ``difference_bars`` is here for the same reason: a bar is placed over the
#: panels already built (``diffbars``), so adding one only redraws.
#:
#: ``comparison`` is here too (plan D5): the transform runs per figure on the
#: sample rows (``compare``), never on the planned frames, so a toggle or a new
#: reference level reuses the loaded, filtered, fanned-out frames. The y
#: limits it changes are memoised per ``ExtentMode``, which carries it.
_PLAN_IRRELEVANT_FIELDS = (
    "kind",
    "facet",
    "style",
    "aliases",
    "colors",
    "panel_overrides",
    "difference_bars",
    "stat_marks",
    "derived",
    "comparison",
    # Binned and fitted per figure, over rows the plan already holds.
    "histogram",
    "kde",
    "regression",
    # Stacking moves bars already computed (`render.base.stack_offsets`).
    "bar",
)

#: How many plans are kept. Two: the pattern being served is narrow — the panel
#: re-resolves the SAME data repeatedly while the user changes how it is drawn.
#:
#: Cheap to hold, because the frames in a plan are the NESTED ones. Exploding
#: moved into the figures (``_Plan.explode``), so a plan for a 1-D measure keeps
#: the 24-row frame rather than the 17-million-sample one. Had these two changes
#: landed the other way round, this cache would have been the memory problem.
_PLAN_CACHE_ENTRIES = 2

#: ``(id(table), spec key) -> (table, plan)``.
#:
#: The table is kept in the VALUE, not just the key, and that is load-bearing:
#: a strong reference pins the object so CPython cannot recycle its ``id`` onto
#: a different table and serve this plan for it. (The same id-reuse trap the
#: GUI's source cache documents.) Lookups still verify identity before
#: returning, so the pinning is belt-and-braces rather than the only guard.
_plan_cache: dict[tuple, tuple[LongTable, "_Plan"]] = {}
_plan_cache_lock = threading.Lock()


def _plan_cache_key(spec: PlotSpec, table: LongTable) -> "tuple | None":
    """A hashable identity for "this spec's data question, against this table".

    Returns None when the spec cannot be serialized, which disables caching for
    that call rather than failing it — a plan that cannot be keyed is still a
    perfectly good plan.
    """
    try:
        raw = spec.to_dict()
        for field_name in _PLAN_IRRELEVANT_FIELDS:
            raw.pop(field_name, None)
        # Each layer's own look is presentation, like the lead's above (its
        # kind, colour, weights; `layer_styles`): only which layers there are
        # and what they load (already in the table's identity) are the data
        # question. Without this, Line -> Band re-planned (test_ylimits).
        raw.pop("layer_styles", None)
        # The other reduction groups are planned on their own (reduce.compose).
        raw.pop("overlays", None)
        raw["layers"] = [
            {"name": layer.get("name"), "slots": layer.get("slots")}
            for layer in raw.get("layers") or []
        ]
        # `kind` is dropped above as presentation — and for a 1-D measure it is
        # NOT, because the kind decides whether the measure is collapsed to a
        # scalar first (`collapse.collapses`). So the DECISION goes in the key,
        # rather than the kind: box and violin still share one plan, and a line
        # and a violin of the same 1-D measure — different frames, different
        # roles, different y limits — can never share one.
        collapsing = cell_collapses(spec, table)
        # A text measure: the KIND decides what its numbers are (count, %,
        # category positions), and the kind is dropped above as presentation
        # — so the mode goes in the key, as the collapse decision does.
        # A kind a text measure cannot take keys its own plan, so `validate`
        # refuses it rather than a cached bar plan drawing it.
        mode = categorical_mode(spec, table)
        raw["__categorical_mode"] = (
            "" if mode is None
            else str(mode) if spec.kind in CATEGORICAL_KINDS
            else f"{mode}!{spec.kind}"
        )
        if not collapsing:
            # Only meaningful while collapsing; in the key unconditionally it
            # would invalidate a line's plan when the statistic dropdown moved.
            raw.pop("cell_statistic", None)
        return (
            id(table),
            json.dumps(raw, sort_keys=True, default=str),
            collapsing,
        )
    except Exception:  # pragma: no cover - a spec that will fail louder later
        return None


def _short(value: Any, limit: int = 60) -> str:
    """One spec field, short enough to sit in a log line."""
    text = json.dumps(value, sort_keys=True, default=str)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _differing_fields(wanted: str, cached: str) -> "list[str] | None":
    """Top-level spec field names that differ, or None if either key is not
    a spec JSON (nothing but ``_plan_cache_key`` should ever put one there)."""
    try:
        a, b = json.loads(wanted), json.loads(cached)
        return [n for n in sorted(set(a) | set(b)) if a.get(n) != b.get(n)]
    except Exception:
        return None


def _describe_differences(wanted: str, cached: str, limit: int = 3) -> list[str]:
    """``field: cached -> wanted``, capped so one miss is one log line."""
    names = _differing_fields(wanted, cached) or []
    a, b = json.loads(wanted), json.loads(cached)
    shown = [f"{n}: {_short(b.get(n))} -> {_short(a.get(n))}" for n in names[:limit]]
    if len(names) > limit:
        shown.append(f"(+{len(names) - limit} more)")
    return shown


def _plan_cache_miss_reason(key: tuple, table: LongTable) -> str:
    """Why this lookup missed — the one thing a ``build_plan`` line cannot say.

    On 2026-09-13 the log showed four consecutive resolves of the SAME figure,
    each rebuilding the plan: identical roles, identical output, four misses.
    A hit logged at DEBUG and a miss logged nothing at all, so there was no way
    to tell a GUI firing four times from a spec field churning between four
    otherwise-identical requests — two very different bugs. This names which.
    """
    with _plan_cache_lock:
        entries = list(_plan_cache)
    if not entries:
        return "cache empty (first resolve of this table)"

    table_id, wanted, collapsing = key
    same_table = [k for k in entries if k[0] == table_id]
    if not same_table:
        return (
            f"no entry for this table ({len(entries)} cached for other table(s)) "
            f"— the table object changed: a rebuilt source, an invalidate(), or "
            f"a plan evicted by another variable (cache holds "
            f"{_PLAN_CACHE_ENTRIES})"
        )
    # Same table, so the SPEC is what differs. Report the CLOSEST cached spec:
    # the fields it disagrees on are exactly what is churning between requests.
    comparable = [k for k in same_table if _differing_fields(wanted, k[1]) is not None]
    if not comparable:
        return f"{len(same_table)} entry(ies) for this table, none comparable"
    closest = min(comparable, key=lambda k: len(_differing_fields(wanted, k[1]) or []))
    differences = _describe_differences(wanted, closest[1])
    if not differences and closest[2] != collapsing:
        # The spec JSON matches and the plans still differ: the plot KIND moved
        # a 1-D measure into or out of its collapsed form, which is a different
        # frame rather than a different drawing (`_plan_cache_key`). Said plainly
        # because "identical spec, cache miss" otherwise reads as a cache bug.
        return (
            "same spec, different collapse: the kind "
            f"{'now collapses' if collapsing else 'no longer collapses'} this "
            "1-D measure to a scalar"
        )
    if not differences:
        # Same table id AND same spec, yet the lookup missed. Either CPython
        # recycled the id onto a different object (the trap `_plan_cache`'s
        # value-side reference exists to make impossible — worth shouting about
        # if it ever appears), or another thread evicted the entry in between.
        with _plan_cache_lock:
            stored = _plan_cache.get(closest)
        if stored is not None and stored[0] is not table:
            return "same key, different table object — an id was reused"
        return "key matched but the entry was evicted concurrently"
    return f"spec differs in {len(differences)} field(s): " + "; ".join(differences)


def clear_plan_cache() -> None:
    """Drop every cached plan.

    The data underneath a plan cannot change without the table object changing
    too (sources rebuild tables rather than mutating them), so this exists for
    tests and for callers that would rather not hold the frames.
    """
    with _plan_cache_lock:
        _plan_cache.clear()


@takes_compiled
def resolve(
    spec: PlotSpec,
    table: LongTable,
    *,
    max_points: int | None = None,
    narrate: bool = False,
    on_figure=None,
) -> list[ResolvedPlot]:
    """
    Reduce ``spec`` against ``table``.

    Returns one :class:`ResolvedPlot` per combination of the spec's ITERATE
    factors — the interactive equivalent of the pipeline's ``for_each`` fan-out
    over iterated schema keys. The two must always produce the same figure set;
    ``tests/test_fanout_parity.py`` asserts it.

    ``narrate`` logs each figure and each phase **while it runs** rather than
    only on exit — for the interactive save, where one figure is minutes of work
    and the silence was indistinguishable from a hang. It is opt-in, not implied
    by ``max_points=None``: a pipeline endpoint also resolves at full resolution,
    once per iteration, and a 500-iteration run does not want eight lines each.

    ``on_figure(position, total, label)`` is called **as each figure starts**,
    for a caller reporting progress to a user. Before, not after: a fan-out of
    two figures that reports only completions is silent for the entire first
    figure, which is the half of the time the user is actually waiting.

    An empty spec (``PlotSpec.is_empty``) resolves to no figures. It is a valid
    state (Plot Studio with every variable removed), not an error.
    """
    if spec.is_empty:
        Log.info("[empty_spec] resolve: no variable plotted, no figures", layer=LAYER)
        return []
    if spec.overlays:
        # Layers in several reduction groups: each group resolved on its own,
        # then overlaid (reduce.compose, the one owner).
        from .compose import compose

        lead = resolve(
            replace(spec, overlays=[]), table,
            max_points=max_points, narrate=narrate, on_figure=on_figure,
        )
        others = [
            resolve(group, group_table, max_points=max_points, narrate=narrate)
            if group_table is not None
            else []
            for group, group_table in _overlay_pairs(spec, table)
        ]
        return compose(spec, lead, others)
    with Log.timer(
        "resolve", layer=LAYER, extra=str(spec.kind), live=narrate
    ) as timing:
        with timing.phase("plan"):
            plan = _plan(spec, table)
        # Merged once per resolve (the project layer is read live, here) and
        # summarised once; each figure is told its roles by `_build_figure`.
        text = display_text(plan.spec, plan.table)
        log_summary(text, plan.table)
        # The colour pins, the same way: merged once, told their roles per figure.
        colors = mark_colors(plan.spec, plan.table)
        log_colors(colors, plan.table)

        total = len(plan.groups)
        Log.info(
            "resolving %s of %r: %d figure(s) over %s%s",
            spec.kind,
            plan.spec.value_text,
            total,
            plan.iterate or "no fan-out",
            "" if max_points else " at full resolution (no downsampling)",
            layer=LAYER,
        )

        figures: list[ResolvedPlot] = []
        for position, (key, group) in enumerate(plan.groups, start=1):
            timing.note("figure %d/%d: %s", position, total, _figure_label(key) or "-")
            if on_figure is not None:
                on_figure(position, total, _figure_label(key))
            figures.append(
                _build_figure(
                    group,
                    plan.spec,
                    plan.table,
                    plan.roles,
                    plan.shape,
                    plan.index_column,
                    figure_key=key,
                    max_points=max_points,
                    explode=plan.explode,
                    narrate=narrate,
                    y_scope=plan.y_scope,
                    y_limits=plan.y_limits,
                    text=text,
                    colors=colors,
                    axis_frame=plan.frame,
                )
            )
            _attach_references(figures[-1], group, plan)
        for figure in figures:
            figure.fanout_notes = plan.notes
            figure.data_warnings = plan.data_warnings
            figure.reduction = _with_plan_steps(plan, figure)
            _attach_temporal(figure, plan)
            _attach_categories(figure, plan)
        for position, figure in enumerate(figures):
            figure.difference_siblings = [
                figures[other] for other in _difference_sibling_indices(plan, position)
            ]

        Log.info(
            "resolved %s of %r: %d figure(s) over %s, %d panel(s), %d row(s)",
            spec.kind,
            plan.spec.value_text,
            len(figures),
            plan.iterate or "no fan-out",
            sum(len(f.panels) for f in figures),
            sum(f.row_count for f in figures),
            layer=LAYER,
        )
        return figures


def _overlay_pairs(spec, table: LongTable) -> list[tuple[Any, "LongTable | None"]]:
    """``(compiled group, its table)`` for every reduction group after the
    lead, by position (``CompiledSpec.overlays`` and ``LongTable.overlays``
    are built from the same ``reduction_groups``). A table built for
    another spec may carry fewer: the missing groups are drawn nowhere, and
    the log says so."""
    tables = list(getattr(table, "overlays", []) or [])
    if len(tables) != len(spec.overlays):
        Log.warn(
            "[compose] %d overlay group(s) compiled but the table carries %d; "
            "the missing ones are not drawn",
            len(spec.overlays),
            len(tables),
            layer=LAYER,
        )
    tables += [None] * (len(spec.overlays) - len(tables))
    return list(zip(spec.overlays, tables))


def _figures_agreeing(spec, table: LongTable, key: dict, *, max_points: int | None) -> list[ResolvedPlot]:
    """Every figure of ``spec``'s fan-out whose key agrees with ``key`` on
    the keys both carry, built the way :func:`resolve` builds each one: what
    :func:`resolve_one` needs of an overlay group without building its whole
    fan-out."""
    from .compose import _agrees

    plan = _plan(spec, table)
    text = display_text(plan.spec, plan.table)
    colors = mark_colors(plan.spec, plan.table)
    out = []
    for figure_key, group in plan.groups:
        if not _agrees(figure_key, key):
            continue
        figure = _build_figure(
            group,
            plan.spec,
            plan.table,
            plan.roles,
            plan.shape,
            plan.index_column,
            figure_key=figure_key,
            max_points=max_points,
            explode=plan.explode,
            y_scope=plan.y_scope,
            y_limits=plan.y_limits,
            text=text,
            colors=colors,
            axis_frame=plan.frame,
        )
        _attach_references(figure, group, plan)
        figure.fanout_notes = plan.notes
        figure.data_warnings = plan.data_warnings
        figure.reduction = _with_plan_steps(plan, figure)
        _attach_temporal(figure, plan)
        _attach_categories(figure, plan)
        out.append(figure)
    return out


@dataclass
class _Plan:
    """Everything decided before any figure is built.

    Split out so one figure of a fan-out can be built without building the
    others — every step here is shared by all of them, and every step below is
    per figure.
    """

    spec: PlotSpec
    table: LongTable
    roles: dict
    shape: Shape
    index_column: str | None
    #: Whether each figure must explode its own 1-D rows into samples.
    #:
    #: The explode used to happen once, HERE, over the whole frame — and that
    #: made a fan-out pay for every figure in it on every resolve. The
    #: 2026-09-11 log shows the cost plainly: ``exploded 1-D measure
    #: 'FilteredEMG': 48 row(s) -> 17119200 sample(s)`` immediately followed by
    #: ``downsampled 8906400 row(s)`` — half the samples were built for a figure
    #: the panel was not showing and threw away. At 30 subjects it is 30x.
    #:
    #: So the frames below stay nested and each figure explodes its own group.
    #: Grouping first is safe because the fan-out keys are ordinary factor
    #: columns, present and unchanged before the explode; exploding only ever
    #: multiplies rows WITHIN a group.
    explode: bool
    iterate: list[str]
    notes: list[str]
    #: ``(figure_key, frame)`` per figure, IN ORDER. The frames are views, and
    #: still nested: the expensive per-figure work (exploding, aggregating,
    #: panels, downsampling) has not happened yet.
    groups: list[tuple[dict, "pd.DataFrame"]]
    #: The post-filter frame the groups were cut from — what the y limits are
    #: computed over, kept so a second extent mode can be answered later
    #: without re-running the filters.
    frame: "pd.DataFrame" = field(default_factory=pd.DataFrame)
    #: The y-limit scope, after ineligible factors were dropped.
    y_scope: list[str] = field(default_factory=list)
    #: A datetime y measure's axis (``temporal.apply_temporal``), or None.
    temporal: Any = None
    #: A datetime x measure's axis (``temporal.apply_temporal_x``), or None.
    temporal_x: Any = None
    #: ``cell.all_nan_warning`` over ``frame``. On the plan, not computed per
    #: figure, so a plan-cache HIT still carries it to every figure.
    data_warnings: list[str] = field(default_factory=list)
    #: The reduction steps the rows went through, in the order applied
    #: (``reduction.ReductionPlan``): the cell collapse, the
    #: categorical rewrite, then the filters. Codegen prints the same steps;
    #: every figure carries them.
    reduction: ReductionPlan = field(default_factory=ReductionPlan)
    #: ``{scope values: (low, high)}`` for the WHOLE fan-out, computed here
    #: rather than per figure — a scope of ``[]`` means one range across every
    #: figure, including the ones ``resolve_one`` never builds. Computed off the
    #: table (see :mod:`scistackplot.reduce.ylimits`), so knowing it costs a numpy pass
    #: over 48 rows rather than a reduction of 17 million.
    #:
    #: This is the entry for the CALLER's extent mode, attached by
    #: `_with_y_limits`; `y_limits_by_mode` is the memo behind it.
    y_limits: dict = field(default_factory=dict)
    #: ``{ExtentMode: y_limits}``. The plan is keyed by the data question and
    #: deliberately not by the plot kind — but a band draws ``centre ± spread``
    #: and a line draws the observations, so the same rows give different
    #: limits per kind. Until 2026-09-14 a LINE -> BAND switch was a cache HIT
    #: that drew the band inside the line's limits. Memoised per mode rather
    #: than added to the key, so a kind switch still costs only the limits
    #: (25 ms in scistack.log) and never the variants, filters and fan-out.
    #:
    #: The one field of a cached plan that is written after construction —
    #: under `_plan_cache_lock`, and only ever ADDED to; `replace()` copies
    #: share the dict, which is what lets a copy fill the cached plan's memo.
    y_limits_by_mode: dict = field(default_factory=dict)

    @property
    def labels(self) -> list[str]:
        """Every figure's label — knowable without building any of them."""
        return [
            ", ".join(f"{k}={v}" for k, v in key.items()) for key, _ in self.groups
        ]


@takes_compiled
def _plan(spec: PlotSpec, table: LongTable) -> _Plan:
    """Resolve everything up to, but not including, per-figure work.

    Memoized. Every control change re-resolves, and most of them — plot kind,
    grid shape, colours — do not change a single row of what is planned here,
    yet each one re-folded the variants, re-ran the filters and re-grouped the
    frame. Concurrent duplicates made it worse: the 2026-09-11 log shows four
    resolves in flight at once, each redoing all of it.

    A cached plan is shared, never copied, so the same rule the tables rely on
    applies here too: nothing downstream mutates it. ``_build_figure`` takes the
    group frames and builds new ones (explode, collapse, downsample, panels).
    The single exception is the y-limit memo (`_Plan.y_limits_by_mode`), which
    is only ever added to, under the cache lock.
    """
    key = _plan_cache_key(spec, table)
    if key is not None:
        with _plan_cache_lock:
            hit = _plan_cache.get(key)
        # Identity re-checked under the assumption that ids can be recycled;
        # the strong reference held below should make this impossible.
        if hit is not None and hit[0] is table:
            # INFO, not DEBUG. This cache is the difference between a control
            # change costing nothing and costing a full plan, and the only
            # visible trace of a miss was a `build_plan` timing line that never
            # said it WAS a miss. One line per resolve, either way.
            Log.info(
                "plan cache: HIT (%d entries) — no plan rebuilt",
                len(_plan_cache),
                layer=LAYER,
            )
            plan = _with_presentation(hit[1], spec)
            # The kind is not in the key, and `validate` has a kind rule (a
            # box needs a sample, a spaghetti two layers): a plan built for a
            # bar must not quietly serve a box that could not have been built.
            validate(plan.spec, plan.table)
            return _with_y_limits(plan, spec)
        Log.info("plan cache: MISS — %s", _plan_cache_miss_reason(key, table), layer=LAYER)
    else:
        Log.info(
            "plan cache: DISABLED for this call — the spec did not serialize",
            layer=LAYER,
        )

    plan = _build_plan(spec, table)

    if key is not None:
        with _plan_cache_lock:
            _plan_cache[key] = (table, plan)
            while len(_plan_cache) > _PLAN_CACHE_ENTRIES:
                _plan_cache.pop(next(iter(_plan_cache)))
    return _with_y_limits(_with_presentation(plan, spec), spec)


@takes_compiled
def planned_y_limits(
    spec: PlotSpec, table: LongTable
) -> tuple[list[str], dict[tuple, tuple[float, float]]]:
    """``(scope, {scope values: (low, high)})`` — the limits the preview draws.

    The one owner of "what y range does this spec get". ``codegen`` bakes these
    numbers into an exported figure, and it used to recompute them itself from
    the table it was handed — which had never been through ``apply_filters``,
    so a location filter that dropped the lowest subject left the export's floor
    at that subject's value while the preview's floor had moved up (2026-09-24).
    Reading the plan instead means the export cannot see different rows, a
    different collapse, or a different scope from the preview.

    ``table`` is the BASE table (before variant sets and level groups), exactly
    as :func:`resolve` takes it. With manual limits the dict is empty — the
    data is never consulted — and callers read ``spec.y_axis`` instead.
    """
    plan = _plan(spec, table)
    return list(plan.y_scope), dict(plan.y_limits)


@takes_compiled
def planned_temporal(spec: PlotSpec, table: LongTable):
    """The datetime y axis the preview draws (``temporal.TemporalAxis``), or
    None — read off the plan, as :func:`planned_y_limits` is, so the export's
    tick format is the preview's. ``table`` is the BASE table."""
    return _plan(spec, table).temporal


@takes_compiled
def planned_temporal_x(spec: PlotSpec, table: LongTable):
    """The datetime X axis the preview draws, or None — a datetime x
    measure, or a histogram of a datetime measure (binned along x). Read off
    the plan like :func:`planned_temporal`. ``table`` is the BASE table."""
    plan = _plan(spec, table)
    if spec.kind in UNIVARIATE_KINDS:
        return plan.temporal
    return plan.temporal_x


def _with_presentation(plan: "_Plan", spec: PlotSpec) -> "_Plan":
    """Put the look-only fields back onto a plan's spec.

    Necessary because ``_build_figure`` reads ``plan.spec`` — not the caller's
    spec — for the plot kind, the facet grid and the style. Those are exactly
    the fields the cache key ignores, so without this a cached plan would render
    the FIRST kind it was built with and switching from lines to a box plot
    would silently do nothing.

    Driven off the same constant as the key, so the two cannot drift: a field
    excluded from the key is, by construction, restored here.
    """
    changed = {
        name: getattr(spec, name)
        for name in _PLAN_IRRELEVANT_FIELDS
        if getattr(plan.spec, name) != getattr(spec, name)
    }
    if not changed:
        return plan
    return replace(plan, spec=replace(plan.spec, **changed))


def _with_y_limits(plan: "_Plan", spec: PlotSpec) -> "_Plan":
    """Attach the y limits for THIS spec's extent mode, computing them once.

    The companion of :func:`_with_presentation` for the one thing a kind
    switch does change about the data: the drawn extent. ``plan.spec`` already
    carries the caller's kind and style by the time this runs, so the mode is
    read off it.

    Manual limits short-circuit: with both ends typed by hand the data is never
    consulted, and ``y_axis`` is in the plan key anyway.
    """
    if spec.y_axis.is_manual:
        return replace(plan, y_limits={}) if plan.y_limits else plan
    mode = ExtentMode.for_spec(plan.spec, plan.roles, plan.table)
    with _plan_cache_lock:
        found = plan.y_limits_by_mode.get(mode)
    if found is None:
        # INFO on a miss only: a hit is the normal case and the plan-cache line
        # above already says one resolve happened. A miss is the moment a kind
        # switch costs something, and this line is what it cost.
        Log.info(
            "y limits: MISS for mode (%s) — computing over %d row(s)",
            mode.describe(),
            len(plan.frame),
            layer=LAYER,
        )
        with Log.timer("y_limits", layer=LAYER, extra=mode.describe()):
            found = _compute_y_limits(plan)
        with _plan_cache_lock:
            plan.y_limits_by_mode.setdefault(mode, found)
    if plan.y_limits is found:
        return plan
    return replace(plan, y_limits=found)


def _compute_y_limits(plan: "_Plan") -> dict:
    """The whole fan-out's limits for `plan.spec`'s extent mode, off its frame."""
    limits = reducer_for(plan.table).y_extents(
        plan.frame, plan.spec, plan.table, plan.y_scope, plan.roles
    )
    categories = _category_positions(plan)
    if categories:
        # Category positions: every category in view, half a slot of air at
        # each end, in every panel — the axis is the list of categories, not
        # the extent of whichever ones a panel happens to hold.
        span = (-0.5, len(categories) - 0.5)
        limits = {key: span for key in limits} or {(): span}
    return limits


def _build_plan(spec: PlotSpec, table: LongTable) -> _Plan:
    """:func:`_plan` without the cache — always does the full work.

    Phase-timed end to end: on 2026-09-13 a ``plot_resolve`` cleared its whole
    DuckDB phase in 16 ms and then never reached the render, so every candidate
    for the missing time was in here — and all of it logged at DEBUG, with the
    file sink at INFO (.claude/plot-at-scale-plan.md §1).
    """
    with Log.timer("build_plan", layer=LAYER, extra=str(spec.kind)) as timer:
        return _build_plan_timed(spec, table, timer)


def _build_plan_timed(spec: PlotSpec, table: LongTable, timer) -> _Plan:
    """:func:`_build_plan`'s body, with ``timer`` supplying the phases."""
    # The table arrives with every layer narrowed to its variant and stacked
    # (`reduce.layers`, via `source.layer_table`). Under a plot level each
    # layer then gets its panel (`reduce.panel_assignment`, the one owner).
    with timer.phase("panels"):
        table = with_panels(spec.all_layers or spec.layers, spec.figure_level, table)
    # The derived table that rewrites the MEASURE: a
    # scalar kind selected for a 1-D measure reduces every cell to one value
    # here, and everything below this line sees an ordinary scalar measure.
    #
    # Its position is load-bearing. Before `validate`, so the rules that refuse
    # a factor on X for a 1-D measure (whose x axis is its own index) permit one
    # once the measure genuinely is scalar. Before `apply_filters`, so a range
    # filter on the measure filters the collapsed value — the only thing it
    # could mean. Before `y_limits`, so extents are taken over one float per
    # record rather than every sample.
    with timer.phase("collapse_1d"):
        # Taken BEFORE the collapse — afterwards the measure is scalar and the
        # table can no longer say it was ever anything else. The figure has to
        # carry it: a violin of trial means and a violin of raw samples look
        # identical and mean entirely different things.
        collapsed_note = cell_collapse_note(spec, table)
        collapse = collapse_step(spec, table)
        table = apply_cell_collapse(spec, table)
    # The fifth derived table: a text measure becomes numbers — one-hot
    # counts / proportions with a `Level` factor, or category positions
    # (scistackplot.reduce.categorical). After the cell collapse (text is never
    # 1-D) and before `validate` / `apply_filters`, so everything below sees
    # a scalar measure. It also returns the SPEC: a filter on the text
    # measure filters records here, before the rewrite, and is consumed.
    with timer.phase("categorical"):
        rewrite = categorical_step(spec, table)
        spec, table = apply_categorical(spec, table)
    # The fourth derived table: a datetime measure becomes wall-clock ms in
    # the spec's time zone mode (scistackplot.reduce.temporal). Before `validate` and
    # `apply_filters` for the same reasons as the collapse above, and before
    # `y_limits`, which then run on ordinary numbers.
    with timer.phase("temporal"):
        try:
            table, temporal_axis = apply_temporal(spec, table)
            # An x-y plot's datetime x measure, the same way (its own axis).
            table, temporal_x = apply_temporal_x(spec, table)
        except ValueError as exc:  # an unknown zone: the spec's fault, said as one
            raise RoleError(f"time_zone: {exc}") from exc
    with timer.phase("roles"):
        spec = drop_unknown_roles(spec, table)
        validate(spec, table)
        roles = complete_roles(spec, table)

    frame = table.frame
    with timer.phase("apply_filters"):
        match_warnings = key_match_warnings(frame, spec)
        frame = apply_filters(frame, spec)

    y_measure = spec.y_measure
    shape = table.shape_of(y_measure)
    index_column = spec.index_column or table.index_column or DEFAULT_INDEX_COLUMN

    # Whether each figure has to explode its own rows. Deliberately NOT done
    # here — see `_Plan.explode`.
    explode = shape is Shape.SERIES_1D and not table.measure(y_measure).exploded
    if shape is not Shape.SERIES_1D:
        index_column = None

    # INFO, not DEBUG: this one line says how much data survived the filter, and
    # it is the first thing anyone needs when a resolve does not come back. The
    # extent reports cells and samples, because `rows` alone cannot tell a frame
    # of short arrays from a frame of quarter-million-sample ones.
    Log.info(
        "resolve: measure=%s shape=%s kind=%s post-filter %s roles=%s",
        spec.value_text,
        shape,
        spec.kind,
        format_extent(frame_extent(frame, [y_measure])),
        {k: str(v) for k, v in roles.items()},
        layer=LAYER,
    )

    # A factor can be absent from the frame if it was filtered to nothing;
    # grouping by it would raise rather than degrade. (An ITERATE factor is
    # never aggregated away — a factor carries one role — so moving the
    # collapse into the figures below does not widen what this can miss.)
    with timer.phase("group_fanout"):
        iterate = [name for name in fanout_keys(spec, table) if name in frame.columns]
        if iterate:
            groups = [
                (dict(zip(iterate, key_values, strict=True)), group)
                for key_values, group in _ordered_groups(frame, iterate, table)
            ]
            if not groups:
                # Filtered to nothing UNDER a fan-out. Without a fan-out this
                # case already yields one empty figure (the branch below), and
                # the panel relies on that: "Deselect all" is a legitimate
                # state to pass through while clicking, and an empty figure
                # explains itself (row_count == 0). With ITERATE factors the
                # groupby produced NO groups, `resolve_one` indexed
                # `plan.groups[-1]` and the panel showed "list index out of
                # range" instead (2026-09-14). One empty figure, same as the
                # non-iterating case.
                Log.info(
                    "fan-out over %s has no groups after filtering — one empty "
                    "figure instead of none",
                    iterate,
                    layer=LAYER,
                )
                groups = [({}, frame)]
        else:
            groups = [({}, frame)]

    # Computed HERE, over the filtered frame, for the whole fan-out at once —
    # a scope of [] means one range across every figure, including the ones
    # `resolve_one` deliberately never builds. Off the table rather than off the
    # figures, so it stays a numpy pass over 48 rows (see `ylimits`).
    #
    # Timed separately because that "48 rows" assumption is exactly what a
    # 419-location variable breaks: `_raw_extents` walks every cell of the
    # measure column in a Python loop, and it is the one step here that
    # deliberately spans figures `resolve_one` will never build.
    #
    # Only THIS spec's extent mode is computed; another kind's is answered by
    # `_with_y_limits` on first use and memoised on the plan.
    plan = _Plan(
        spec=spec,
        table=table,
        roles=roles,
        shape=shape,
        index_column=index_column,
        explode=explode,
        iterate=iterate,
        notes=[
            *([collapsed_note] if collapsed_note else []),
            *(temporal_axis.notes if temporal_axis else ()),
            *(temporal_x.notes if temporal_x else ()),
        ],
        temporal=temporal_axis,
        temporal_x=temporal_x,
        data_warnings=[
            *([warning] if (warning := all_nan_warning(frame, y_measure, spec.value_text)) else []),
            *match_warnings,
        ],
        # The spec here is the one `apply_filters` read: a categorical rewrite
        # has already consumed a filter on the text measure.
        reduction=ReductionPlan(
            (
                *([collapse] if collapse is not None else []),
                *([rewrite] if rewrite is not None else []),
                *filter_steps(spec).steps,
            )
        ),
        groups=groups,
        frame=frame,
        y_scope=eligible_scope(spec.y_axis.scope, roles, table),
    )
    with timer.phase("y_limits"):
        if not spec.y_axis.is_manual:
            mode = ExtentMode.for_spec(spec, roles, table)
            plan.y_limits = _compute_y_limits(plan)
            plan.y_limits_by_mode[mode] = plan.y_limits
    return plan


@takes_compiled
def resolve_one(
    spec: PlotSpec,
    table: LongTable,
    index: int,
    *,
    max_points: int | None = None,
    narrate: bool = False,
    at: dict[str, Any] | None = None,
) -> tuple[ResolvedPlot, list[str], int]:
    """Build ONE figure of a fan-out. Returns ``(figure, every label, index)``.

    ``at`` opens the fan-out ON a location (``{"subject": "3"}``, the Data
    view's "Plot…"): the figure it names wins over ``index``
    (:func:`figure_position`). A location no figure matches falls back to
    ``index``, with a warning naming both.

    The interactive panel shows one figure at a time and serializes only that
    one, but it was reducing all of them to get there: ``resolve`` builds every
    figure, and building a figure is where the cost is — panels, aggregation and
    downsampling over the whole group. A two-figure fan-out therefore cost twice
    what the user was looking at, every time any control moved.

    Nothing is lost by deferring the rest. The fan-out's SIZE and LABELS come
    from the group keys (:attr:`_Plan.labels`), which are known as soon as the
    frame is grouped — the labels never depended on the figures being built.

    ``index`` is clamped rather than rejected: the fan-out shrinks whenever a
    filter or a variant selection narrows the data, and the panel's cursor is a
    moment behind the spec it is already re-resolving. An out-of-range index is
    a normal transient.

    ``narrate`` is opt-in, exactly as in :func:`resolve`.

    Layers in several reduction groups: the LEAD group's fan-out is the
    plot's (its labels and positions); each other group contributes the
    figures that agree with the one built (``reduce.compose``).
    """
    if spec.overlays:
        from .compose import compose_figure

        figure, labels, position = resolve_one(
            replace(spec, overlays=[]), table, index,
            max_points=max_points, narrate=narrate, at=at,
        )
        others = [
            _figures_agreeing(group, group_table, figure.figure_key, max_points=max_points)
            if group_table is not None
            else []
            for group, group_table in _overlay_pairs(spec, table)
        ]
        return compose_figure(figure, others, spec), labels, position
    with Log.timer(
        "resolve_one", layer=LAYER, extra=str(spec.kind), live=narrate
    ) as timing:
        with timing.phase("plan"):
            plan = _plan(spec, table)
        text = display_text(plan.spec, plan.table)
        log_summary(text, plan.table)
        # The colour pins, the same way: merged once, told their roles per figure.
        colors = mark_colors(plan.spec, plan.table)
        log_colors(colors, plan.table)
        position = max(0, min(int(index), len(plan.groups) - 1))
        if at:
            found = figure_position([key for key, _ in plan.groups], at)
            if found is None:
                Log.warn(
                    "[figure_at] no figure matches %s; showing figure %d of %d "
                    "(first keys: %s)",
                    at,
                    position + 1,
                    len(plan.groups),
                    "; ".join(_figure_label(k) for k, _ in plan.groups[:5]) or "none",
                    layer=LAYER,
                )
            else:
                Log.info(
                    "[figure_at] %s is figure %d of %d (%s)",
                    at,
                    found + 1,
                    len(plan.groups),
                    _figure_label(plan.groups[found][0]) or "no fan-out",
                    layer=LAYER,
                )
                position = found
        key, group = plan.groups[position]
        if narrate:
            Log.info(
                "resolving %s of %r: figure %d of %d (%s) at full resolution "
                "(no downsampling)",
                spec.kind,
                plan.spec.value_text,
                position + 1,
                len(plan.groups),
                _figure_label(key) or "no fan-out",
                layer=LAYER,
            )
        figure = _build_figure(
            group,
            plan.spec,
            plan.table,
            plan.roles,
            plan.shape,
            plan.index_column,
            figure_key=key,
            max_points=max_points,
            explode=plan.explode,
            narrate=narrate,
            y_scope=plan.y_scope,
            y_limits=plan.y_limits,
            text=text,
            colors=colors,
            axis_frame=plan.frame,
        )
        figure.fanout_notes = plan.notes
        figure.data_warnings = plan.data_warnings
        figure.reduction = _with_plan_steps(plan, figure)
        _attach_temporal(figure, plan)
        _attach_categories(figure, plan)
        _attach_references(figure, group, plan)
        siblings = _difference_sibling_indices(plan, position)
        if siblings:
            with timing.phase("difference_siblings", extra=f"{len(siblings)} figure(s)"):
                figure.difference_siblings = [
                    _build_figure(
                        plan.groups[other][1],
                        plan.spec,
                        plan.table,
                        plan.roles,
                        plan.shape,
                        plan.index_column,
                        figure_key=plan.groups[other][0],
                        max_points=max_points,
                        explode=plan.explode,
                        y_scope=plan.y_scope,
                        y_limits=plan.y_limits,
                        text=text,
                        colors=colors,
                        axis_frame=plan.frame,
                    )
                    for other in siblings
                ]
            Log.info(
                "difference bars: built %d sibling figure(s) that may share this "
                "figure's y range (%s)",
                len(siblings),
                "; ".join(_figure_label(plan.groups[i][0]) for i in siblings),
                layer=LAYER,
            )
        Log.info(
            "resolved %s of %r: figure %d of %d over %s, %d panel(s), %d row(s) "
            "(%d figure(s) not built)",
            spec.kind,
            plan.spec.value_text,
            position + 1,
            len(plan.groups),
            plan.iterate or "no fan-out",
            len(figure.panels),
            figure.row_count,
            len(plan.groups) - 1 - len(siblings),
            layer=LAYER,
        )
        return figure, plan.labels, position


@takes_compiled
def difference_bar_figures(spec: PlotSpec, table: LongTable) -> list[int]:
    """The fan-out positions (for :func:`resolve_one`) of the figures some
    difference bar names — what the export places and bakes in, without
    building the figures no bar names. Off the cached plan."""
    if not spec.difference_bars:
        return []
    plan = _plan(spec, table)
    return [
        index
        for index, (key, _) in enumerate(plan.groups)
        if figure_has_bars(plan.spec, key)
    ]


def _difference_sibling_indices(plan: "_Plan", position: int) -> list[int]:
    """The other figures of the fan-out that carry difference bars and may
    draw a y range figure *position* shares (plan D7): the same values for
    every ITERATE factor in the y scope, and named by some bar
    (``diffbars.figure_has_bars``). A figure no bar names cannot raise
    anything, so it is never built for this."""
    if not plan.spec.difference_bars or len(plan.groups) < 2:
        return []
    key = plan.groups[position][0]
    scoped = [name for name in plan.y_scope if name in key]
    return [
        index
        for index, (other, _) in enumerate(plan.groups)
        if index != position
        and all(
            panel_key_text(other.get(name)) == panel_key_text(key[name]) for name in scoped
        )
        and figure_has_bars(plan.spec, other)
    ]


# ---------------------------------------------------------------------------
# Stage helpers
# ---------------------------------------------------------------------------


def _location_mask(frame: pd.DataFrame, spec: PlotSpec) -> "pd.Series | None":
    """Rows selected by ``spec.location_filter``, or None if it is inert.

    Two clauses, and a row survives both or neither (the whole rule, with the
    cases this is tested against, is docs/claude/location-filter-semantics.md):

    * ``include`` prefixes — a set of PLACES, possibly ragged.
    * ``exclude_levels`` — a standing RULE per key, applied AFTER coverage and
      always winning. "All of subject 01" plus "BL is out" draws subject 01
      minus its BL sessions.

    NULL at a key is not a level: a null row matches no prefix step and is
    dropped by no rule. Cross-cutting records (saved at subject+speed with
    ``timepoint`` NULL) make that routine rather than exotic — without it, the
    first level rule anyone writes would delete every one of them.

    One prefix constrains only the keys it names **that the frame actually
    has**. A key the frame lacks is simply not constrained — the graceful answer
    for a shallower variable (a subject-level Mass has one value for "subject 02
    trial 3", and that is the value that contributes).

    Each prefix carries its own keys, so a non-contiguous location
    (``subject`` + ``speed``, ``timepoint`` NULL) matches the keys it names
    rather than whatever sits at that position in the schema — see
    :class:`~scistackplot.model.spec.LocationFilter`.

    Written as one vectorised comparison per (prefix, key) rather than a row-wise
    tuple match, because :func:`scistackplot.export.codegen` has to emit the *same*
    rule as readable pandas and the two must not be able to disagree. That makes
    the cost O(prefixes x depth) column comparisons; a single-select is one
    prefix, and a ticked subtree collapses to its own short prefix, so the
    common cases are small by construction.
    """
    prefixes = spec.location_filter.prefixes()
    excluded = spec.location_filter.excluded()
    if not prefixes and not excluded:
        return None  # inert: clicking into a picker is not a statement

    mask: "pd.Series | None" = None

    if prefixes:
        named = {key for prefix in prefixes for key, _value in prefix}
        known = [key for key in named if key in frame.columns]
        if not known:
            # Inert rather than empty: a subject-level Mass contributes its one
            # value to every trial, and a trial prefix must not delete it.
            Log.warn(
                "location filter names none of this table's columns (%s) — "
                "those prefixes are ignored",
                ", ".join(sorted(named)),
                layer=LAYER,
            )
        else:
            as_text = {key: frame[key].astype(str) for key in known}
            present = {key: frame[key].notna() for key in known}
            mask = pd.Series(False, index=frame.index)
            for prefix in prefixes:
                matched = pd.Series(True, index=frame.index)
                for key, value in prefix:
                    if key in as_text:
                        matched &= present[key] & as_text[key].isin(
                            value_spellings(value)
                        )
                mask |= matched

    for key, values in excluded.items():
        if key not in frame.columns:
            # The rule's twin of the prefix case above: a table that never
            # carried `trial` must not lose every row to a trial rule.
            Log.debug(
                "location filter excludes %s levels of '%s', a column this "
                "table does not have — no rows dropped",
                len(values),
                key,
                layer=LAYER,
            )
            continue
        spellings: set[str] = set()
        for value in values:
            spellings.update(value_spellings(value))
        drop = frame[key].notna() & frame[key].astype(str).isin(spellings)
        mask = ~drop if mask is None else (mask & ~drop)

    return mask


def _emptied_by(pair: MatchKeys, frame: pd.DataFrame) -> str:
    """What to say when ``pair`` left no row: what each side holds, which is
    nearly always a spelling ("L" vs "Left")."""
    def held(column: str) -> list[str]:
        return sorted(set(frame[column].dropna().astype(str)))[:10]

    return (
        f"{pair.left} {'never equals' if pair.equal else 'always equals'} {pair.right}: "
        f"{pair.left} has {held(pair.left)}, {pair.right} has {held(pair.right)}. "
        "The figure will be empty."
    )


def key_match_warnings(frame: pd.DataFrame, spec: PlotSpec) -> list[str]:
    """One message per ``spec.key_matches`` pair that, on its own, keeps no
    row of the UNFILTERED ``frame`` (``Figure.data_warnings``: the GUI shows
    them, so an empty figure names the comparison that emptied it)."""
    if frame.empty:
        return []
    return [
        *(
            _emptied_by(pair, frame)
            for pair in filter_steps(spec).of_type(MatchKeys)
            if pair.applies(frame.columns) and not pair.mask(frame).any()
        ),
        *comparison_key_warnings(frame, spec),
    ]


def comparison_key_warnings(frame: pd.DataFrame, spec: PlotSpec) -> list[str]:
    """One message per comparison key (``DerivedKey.compare_with``) that a
    ``where=`` filter on the SAME two keys leaves with one level: the filter
    keeps the rows where they agree (or differ), so the key that names both
    outcomes has only one left to draw, and colouring by it paints one
    colour. Said because the two are the same comparison used two ways, and
    having both is almost always a leftover."""
    out: list[str] = []
    pairs = filter_steps(spec).of_type(MatchKeys)
    # The plot's own keys: a compiled spec keeps them on the spec it was
    # compiled from (comparison keys are a plot's own only).
    stored = getattr(spec, "source", None) or spec
    for name, definition in (getattr(stored, "derived_keys", None) or {}).items():
        if not definition.is_comparison or name not in frame.columns:
            continue
        sides = {definition.source, definition.compare_with}
        for pair in pairs:
            if {pair.left, pair.right} != sides:
                continue
            outcome = "equal" if pair.equal else "differ"
            kept = definition.levels.get(outcome)
            message = (
                f"{name} has one level here"
                f"{f' ({kept})' if kept else ''}: the filter where= {pair.text} keeps only the rows "
                f"where the two keys {'agree' if pair.equal else 'differ'}. Remove that filter "
                f"(Figure, Filters) to see both levels of {name}."
            )
            Log.warn("[derived_keys] %s", message, layer=LAYER)
            out.append(message)
    return out


def apply_filters(frame: pd.DataFrame, spec: PlotSpec) -> pd.DataFrame:
    """Rows surviving ``spec.filters`` and ``spec.location_filter``.

    Public because the GUI's pickers report "3 of 12 selected" and that readout
    has to be measured with exactly the rule the figure uses — the same reason
    ``variants.selection_mask`` is shared. A count the figure disagrees with is worse
    than no count.

    Level membership is compared **as text**, matching ``selection_mask``: a
    selection crosses JSON as strings while the column may hold ``01`` (string)
    or ``1`` (int) depending on the source, and a silently empty figure is the
    worst possible answer to a picker the user just clicked.
    """
    location = _location_mask(frame, spec)
    if not spec.filters and location is None and not getattr(spec, "key_matches", None):
        return frame
    mask = pd.Series(True, index=frame.index)
    if location is not None:
        mask &= location
        kept = int(mask.sum())
        excluded = spec.location_filter.excluded()
        Log.debug(
            "location filter: %d -> %d row(s) over %d prefix(es), "
            "omitting %s",
            len(frame),
            kept,
            len(spec.location_filter.prefixes()),
            {key: list(values) for key, values in excluded.items()} or "nothing",
            layer=LAYER,
        )
        # An empty figure has two opposite causes — no data, or a selection
        # that kept none of it — and they look identical on screen. Say which,
        # the way scifor does for a run that filters away every combo.
        if len(frame) and not kept:
            Log.warn(
                "location filter kept none of the %d row(s): %d prefix(es), "
                "omitting %s. The figure will be empty — this is the "
                "selection, not missing data.",
                len(frame),
                len(spec.location_filter.prefixes()),
                {key: list(values) for key, values in excluded.items()} or "nothing",
                layer=LAYER,
            )
    for step in filter_steps(spec).of_type(ValueFilter):
        if step.column not in frame.columns:
            # A spec outlives the table it was written against — a filter naming
            # a column this table lacks is stale, not fatal.
            Log.warn(
                "filter on unknown column %r ignored", step.column, layer=LAYER
            )
            continue
        before = int(mask.sum())
        # The rule is the step's own (reduction.ValueFilter.mask); codegen
        # prints the same step (export.reduction_code).
        mask &= step.mask(frame)
        # Per column, so an empty figure names the filter that emptied it
        # rather than only the total.
        Log.debug(
            "filter on %s: %d -> %d row(s)",
            step.column,
            before,
            int(mask.sum()),
            layer=LAYER,
        )
    for pair in filter_steps(spec).of_type(MatchKeys):
        if not pair.applies(frame.columns):
            missing = [name for name in (pair.left, pair.right) if name not in frame.columns]
            Log.warn(
                "keys compared (%s) ignored: no column %s",
                pair.text, missing, layer=LAYER,
            )
            continue
        before = int(mask.sum())
        mask &= pair.mask(frame)
        kept = int(mask.sum())
        Log.info(
            "keys compared (%s): %d -> %d row(s)",
            pair.text, before, kept, layer=LAYER,
        )
        if before and not kept:
            Log.warn("%s", _emptied_by(pair, frame), layer=LAYER)
    filtered = frame[mask]
    Log.info(
        "filters kept %d of %d row(s)", len(filtered), len(frame), layer=LAYER
    )
    return filtered


def _explode_1d(
    frame: pd.DataFrame, measure: str, index_column: str
) -> tuple[pd.DataFrame, str]:
    """
    Turn one array per row into one row per sample, adding an index column.

    The index is positional (0..n-1 within each original row). A source that
    knows a real axis — time in seconds, percent of gait cycle — supplies it as
    an ordinary column and sets ``LongTable.index_column``, in which case the
    measure arrives already exploded and this never runs.
    """
    if index_column in frame.columns:
        # Caller supplied a real axis but left the arrays nested: unusual, but
        # exploding would misalign it, so refuse loudly rather than corrupt.
        raise ValueError(
            f"Cannot explode 1-D measure {measure!r}: column {index_column!r} "
            f"already exists. Set LongTable.index_column and pre-explode, or "
            f"choose a different PlotSpec.index_column."
        )

    working = frame.copy()
    working[index_column] = working[measure].map(
        lambda v: list(range(len(v))) if _is_sequence(v) else []
    )
    exploded = working.explode([measure, index_column], ignore_index=True)
    exploded = exploded.dropna(subset=[measure])
    exploded[measure] = coerce_numeric(exploded[measure])
    exploded[index_column] = coerce_numeric(exploded[index_column])

    # INFO, not DEBUG: this is the dominant cost of a resolve and the one number
    # that explains a slow panel. A 12-field struct of 1-D arrays goes from a
    # 24-row frame to several million here, and nothing caches the result.
    # Without this line at INFO the only visible trace is the downsample
    # warning, which reports the figure's rows rather than the frame's.
    #
    # Now emitted once per FIGURE BUILT rather than once per resolve (see
    # `_Plan.explode`), which is the point: a fan-out whose figures are not
    # being looked at should produce no line here at all, and a second line
    # appearing is a fan-out actually being rendered, not waste.
    Log.info(
        "exploded 1-D measure %r: %d row(s) -> %d sample(s) (x%d)",
        measure,
        len(frame),
        len(exploded),
        round(len(exploded) / len(frame)) if len(frame) else 0,
        layer=LAYER,
    )
    return exploded, index_column


def _is_sequence(value: Any) -> bool:
    return isinstance(value, (list, tuple, np.ndarray))


def _collapse_levels(
    frame: pd.DataFrame,
    keys: list[str],
    spec: PlotSpec,
    table: LongTable,
    index_column: str | None,
    *,
    pooled: bool = False,
) -> pd.DataFrame:
    """Average the measures over each of ``keys`` in turn — the collapse chain.

    Each step groups on EVERY other factor still in the frame (plus the
    sample index of a 1-D measure), so a key averages away *within* every
    combination of the keys outside it: trial within subject, then subject.
    That is the nested, unweighted mean — each subject counts once however
    many trials it has. ``keys`` comes from ``roles.collapse_steps`` (deepest
    first), never from the roles dict's order.

    ``pooled`` drops every key in ONE step instead — the "weight by N"
    reading, one groupby over everything else. The marks' own chain never
    needs it (``collapse_steps`` empties ``pre`` and lets ``_summarize`` pool),
    but the "Show sample" overlay averages its cut-off keys explicitly and has
    to pool them the same way the marks did, or the points would sit around a
    centre they were not averaged into.

    A step that finds its key already absent (filtered away, or a variable
    saved above that level) is a no-op, logged.

    A **text measure** (``categorical.pooled_reduction``) always pools —
    "Collapse means pool" for every text plot (user, 2026-11-01) — and sums
    its 0/1 indicators for a count instead of averaging them. Decided HERE,
    the one function every chain runs through, so the marks, the overlay,
    the y limits and "Save data" cannot pool one way and draw another.
    """
    passes = collapse_passes(keys, spec, table, index_column, pooled=pooled)
    text_reduction = pooled_reduction(spec, table)
    for key in keys:
        if key not in frame.columns:
            Log.debug("collapse %s: not in the frame, nothing to do", key, layer=LAYER)
    for step in passes:
        if not step.applies_to(frame.columns):
            continue
        before = len(frame)
        keep = step.keep_among(frame.columns)
        # The rule is the step's (reduction.CollapseLevels); codegen prints it.
        frame = step.apply(frame)
        Log.debug(
            "collapse %s within %s: %d -> %d row(s)%s",
            " x ".join(step.dropped) + (" (pooled)" if len(step.dropped) > 1 else ""),
            keep or "nothing",
            before,
            len(frame),
            f" ({step.how} of a text measure's indicators)" if text_reduction else "",
            layer=LAYER,
        )
    return frame


def _sample_frame(
    frame: pd.DataFrame,
    steps: CollapseSteps,
    spec: PlotSpec,
    table: LongTable,
    index_column: str | None,
) -> pd.DataFrame:
    """The SAMPLE rows of one figure: its frame with the pre-collapse run
    (``steps.pre``, deepest first, nested and unweighted).

    What every kind draws (schema-level parity, 2026-09-19) and what "Save
    data" writes by default. One function so the two cannot drift: the
    figure path (``_build_figure``) and the export (``export.plot_data``)
    both call this, never ``_collapse_levels`` with a chain of their own.
    """
    return _collapse_levels(frame, steps.pre, spec, table, index_column)


# ---------------------------------------------------------------------------
# Figure construction
# ---------------------------------------------------------------------------


def _describe_steps(steps: CollapseSteps) -> str:
    """``trial -> subject (sample)`` — the chain, for a timing line."""
    if not steps.all:
        return "nothing collapsed"
    parts = [*steps.pre, " x ".join(steps.sample) + " (sample)"]
    text = " -> ".join(parts)
    if steps.final:
        text += ", averaged into each spaghetti line (not repeated across x)"
    return text


def figure_position(keys: list[dict[str, Any]], at: dict[str, Any]) -> int | None:
    """The first figure of a fan-out that is AT this location, or None.

    A figure is at ``at`` when every step of ``at`` that its key names agrees
    with it, compared by :func:`value_spellings` (the Data view sends ``"1"``,
    a key that round-tripped through DuckDB reads ``1.0``). Steps the key does
    not name are ignored: a location one level deeper than the fan-out still
    finds its figure. A key that shares no step with ``at`` (one figure of the
    whole dataset) is not a match, so the caller keeps its own index.
    """
    wanted = {name: set(value_spellings(value)) for name, value in at.items()}
    for position, key in enumerate(keys):
        shared = [name for name in key if name in wanted]
        if shared and all(str(key[name]) in wanted[name] for name in shared):
            return position
    return None


def _figure_label(figure_key: dict[str, Any]) -> str:
    """``subject=03, pass=1`` — the same text ``ResolvedPlot.figure_label``
    produces, available before the figure exists so the log can name what it is
    working on rather than what it finished."""
    return ", ".join(f"{k}={v}" for k, v in figure_key.items())


def _with_plan_steps(plan: _Plan, figure: ResolvedPlot) -> ReductionPlan:
    """The figure's whole reduction: the plan's shared steps (cell
    collapse, categorical rewrite, filters), then the figure's own (its
    comparison)."""
    return ReductionPlan((*plan.reduction.steps, *figure.reduction.steps))


def _build_figure(
    frame: pd.DataFrame,
    spec: PlotSpec,
    table: LongTable,
    roles: dict[str, Role],
    shape: Shape,
    index_column: str | None,
    *,
    figure_key: dict[str, Any],
    max_points: int | None,
    explode: bool = False,
    narrate: bool = False,
    y_scope: list[str] | None = None,
    y_limits: dict | None = None,
    text: DisplayText | None = None,
    colors: MarkColors | None = None,
    axis_frame: pd.DataFrame | None = None,
) -> ResolvedPlot:
    # ``narrate`` makes this function announce each phase as it starts. A
    # full-resolution figure is minutes of work (scistack.log 2026-09-11: 1543s for
    # two of them), and until the phases said so while they ran, the only
    # evidence available was one summary line that a timed-out save never
    # reached. The interactive path leaves it off: at 20k rows the narration
    # would outnumber the work.
    with Log.timer(
        "build_figure",
        layer=LAYER,
        extra=_figure_label(figure_key) or str(spec.kind),
        live=narrate,
    ) as timing:
        # This figure's own rows, expanded and collapsed here rather than once
        # over the whole fan-out (see `_Plan.explode`). The collapse chain
        # (`roles.collapse_steps`): `pre` keys average away first, deepest
        # first; what remains is the SAMPLE, which every kind draws. Three
        # routes for a 1-D measure that is still nested one cell per row:
        #
        # * BAND / BAR: never exploded. Each panel is summarised straight from
        #   its cells (`reducer.summarize_series`) — the pre-collapse, then
        #   centre ± spread at every position over the sample — and the
        #   transport stride is applied to the SUMMARY afterwards. The old
        #   order (explode, stride, summarise) drew a band over 1/8707th of
        #   the samples at scale, and built 174 M rows to do it.
        # * a pre-collapse, any other kind: `reducer.collapse_series` gives
        #   the per-position means, already exploded (sample levels x kept
        #   factor combinations x positions).
        # * otherwise: `reducer.explode_series`, which may apply the transport
        #   stride itself so only the kept rows' labels are ever gathered.
        # A histogram or regression ignores a log axis (roles.continuous_log_
        # inert): dropped HERE, so every renderer and the layout see a linear
        # figure, and said in the figure's notes.
        continuous_notes: list[str] = []
        if continuous_log_inert(spec):
            spec = replace(spec, style=replace(spec.style, log_x=False, log_y=False))
            continuous_notes.append(CONTINUOUS_LOG_REASON)
            Log.info("%s: log axis ignored — %s", spec.kind, CONTINUOUS_LOG_REASON, layer=LAYER)
        reducer = reducer_for(table)
        steps = collapse_steps(spec, roles, table)
        # Compare to reference (`compare`, plan D1): applied to the SAMPLE rows
        # below, on whichever route builds them, and to the overlay against the
        # same baseline. None when no comparison applies (off or inert).
        comparison = plan_comparison(spec, roles, table)
        comparison_outcome = None
        if steps.final:
            # The one exception to schema-level parity — said at INFO, because
            # the figure then draws means where every other kind draws rows.
            Log.info(
                "spaghetti draws the mean of %s per line: %s",
                " x ".join(steps.final),
                spaghetti_sample_repeats(spec, roles, table, steps.sample)[1],
                layer=LAYER,
            )
        # "Show sample" (PlotSpec.show_sample): the same chain cut before the
        # deepest shown key, run on THIS figure's rows before the marks' own
        # chain consumes them, and drawn as points on top of the marks.
        overlay = _plan_overlay(spec, roles, table, shape, explode)
        overlay_frame: pd.DataFrame | None = None
        summarize_nested = (
            explode
            and spec.kind in SUMMARY_KINDS
            # A compared 1-D band/bar takes the exploded route: the baseline
            # is `compare`'s, over long rows, never restated over cells. The
            # transport stride then runs after the summary is built from the
            # compared rows (`downsample`), not inside the explode.
            and comparison is None
        )
        if comparison is not None and explode and spec.kind in SUMMARY_KINDS:
            Log.info(
                "compare: 1-D %s summarised from exploded rows (the nested-cell "
                "summary does not compare)",
                spec.kind,
                layer=LAYER,
            )
        # What the figure leaves out (`omissions`): the rows going INTO the
        # collapse chain and the sample coming out of it, or the 1-D records.
        raw_frame: pd.DataFrame | None = None
        sample_frame: pd.DataFrame | None = None
        records_frame: pd.DataFrame | None = frame if explode else None
        pre_strided_from: int | None = None
        if explode and not summarize_nested:
            if steps.pre or steps.final:
                with timing.phase("collapse_series", extra=f"{len(frame)} row(s)"):
                    frame, index_column = reducer.collapse_series(
                        frame, spec, roles, index_column, table
                    )
            else:
                with timing.phase("explode", extra=f"{len(frame)} row(s)"):
                    frame, index_column, total = reducer.explode_series(
                        frame, spec.y_measure, index_column, table,
                        # Compared: every position is kept until the baseline
                        # is joined, so a stride cannot drop a reference position.
                        max_points=None if comparison is not None else max_points,
                    )
                    if len(frame) < total:
                        pre_strided_from = total  # the reducer logged the stride
            if comparison is not None:
                with timing.phase("compare", extra=comparison.describe()):
                    frame, _base, comparison_outcome = compare_sample(
                        frame, comparison, spec.y_measure, index_column
                    )
        elif not explode and shape is not Shape.MATRIX_2D:
            # (A 2-D measure's panel is the elementwise mean of its matrices —
            # `matrix_mean` — which pools; the chain has nothing to add there.)
            if overlay is not None:
                # From the rows the marks' chain is about to consume — the same
                # filtered, faceted figure — so a point and its mark agree.
                with timing.phase(
                    "sample_overlay",
                    extra=f"average {overlay.averaged or 'nothing'}, show {overlay.shown}",
                ):
                    overlay_frame = _collapse_levels(
                        frame,
                        overlay.averaged,
                        spec,
                        table,
                        index_column,
                        pooled=spec.aggregate.pooled,
                    )
                    timing.note("%d overlay row(s)", len(overlay_frame))
            with timing.phase("collapse_levels", extra=_describe_steps(steps)):
                # The sample rows — the SAME call "Save data" makes
                # (`export.plot_data`), so the CSV is what the marks see.
                raw_frame = frame
                frame = _sample_frame(frame, steps, spec, table, index_column)
                sample_frame = frame
                if comparison is not None:
                    # Between the pre-collapse and `final`: the sample rows are
                    # what is compared (plan D3). A "Show sample" row joins the
                    # same baseline on the keys it has, so a trial is measured
                    # against its own subject's reference.
                    frame, base, comparison_outcome = compare_sample(
                        frame, comparison, spec.y_measure, index_column
                    )
                    if overlay_frame is not None:
                        overlay_frame, _overlay_outcome = apply_comparison(
                            overlay_frame,
                            comparison,
                            base,
                            spec.y_measure,
                            index_column,
                            what="overlay",
                        )
                # Only a spaghetti whose sample cannot be joined across x
                # (roles.spaghetti_sample_repeats); empty for every other kind.
                frame = _collapse_levels(frame, steps.final, spec, table, index_column)
                if steps.sample:
                    timing.note(
                        "sample = %s%s",
                        " x ".join(steps.sample),
                        " (pooled)" if len(steps.sample) > 1 else "",
                    )

        # The grouping list as THIS kind reads it (`roles.grouping_layers`):
        # ticks in drawing order (outermost first), series ids, the colour.
        # Never reversed here — the spec is innermost-first, and the one place
        # the two orders meet is that function.
        layers = grouping_layers(spec, table, roles, spec.kind)
        color = layers.color if layers.color in frame.columns else None
        x_layers = [name for name in layers.ticks if name in frame.columns]
        series_layers = [name for name in layers.series if name in frame.columns]
        # The sample keys a line / spaghetti draws one polyline each for
        # (`GroupingLayers.units`): part of the series id, never a dash.
        unit_layers = [name for name in layers.units if name in frame.columns]
        if unit_layers:
            timing.note("one line per %s", " x ".join(reversed(unit_layers)))
        # What PARTITIONS the marks, stated apart from what PAINTS them: the
        # coloured layer is one of the ticks / series, so the partition is the
        # same with the colour tag on or off. A log reader comparing two
        # resolves that differ only in `color` should see this line unchanged.
        Log.info(
            "grouping: ticks=%s (outermost first) series=%s units=%s -> marks "
            "partitioned by %s; colour=%s paints only",
            x_layers,
            series_layers,
            unit_layers,
            [*x_layers, *series_layers, *unit_layers],
            color,
            layer=LAYER,
        )
        # Several factors may be faceted at once; their combined levels are the
        # panels, and FacetOptions decides how those panels are arranged.
        facet_names = [
            name
            for name, role in roles.items()
            if role is Role.FACET and name in frame.columns
        ]
        # Panel keys nest in the plot's own key order, outermost first, the
        # order the keys on the axes nest in too (`PlotSpec.key_order`, which
        # `reduce.layers.reorder_keys` wrote into the table's depths). A
        # factor outside the hierarchy (a dict's fields, the layers) is
        # innermost, in the order it was given. Before 2026-12-12 the order
        # was the roles dict's, so reordering the keys did not reorder panels.
        panel_depths = table.factor_depths
        facet_names.sort(key=lambda name: (panel_depths.get(name) is None, panel_depths.get(name) or 0))
        if len(facet_names) > 1:
            Log.debug("[panels] nested %s (outermost first)", facet_names, layer=LAYER)

        original_rows = pre_strided_from or len(frame)
        # A histogram counts every row and a regression fits every row: a
        # transport stride would change the counts and the line. Their
        # payload is the bars / the points anyway, so neither is strided.
        counts_every_row = spec.kind in (*UNIVARIATE_KINDS, PlotKind.REGRESSION)
        if counts_every_row and max_points is not None and original_rows > max_points:
            Log.info(
                "%s: %d row(s) kept for transport (no stride: it would change the %s)",
                spec.kind,
                original_rows,
                "fit" if spec.kind is PlotKind.REGRESSION else ("counts" if spec.kind is PlotKind.HISTOGRAM else "curves"),
                layer=LAYER,
            )
        if (
            max_points is not None
            and pre_strided_from is None
            and not summarize_nested
            and not counts_every_row
            and original_rows > max_points
        ):
            with timing.phase("downsample"):
                frame = reducer.downsample(frame, max_points, index_column)

        panels: list[Panel] = []

        with timing.phase("facet_groups"):
            if facet_names:
                groups = _ordered_groups(frame, facet_names, table)
            else:
                groups = [((), frame)]

        # The dominant phase at full resolution, and the one worth a per-panel
        # heartbeat: a figure that stops here has stopped in a specific panel.
        with timing.phase("panel_frames", extra=f"{len(groups)} panel(s)"):
            for position, (key_values, group) in enumerate(groups, start=1):
                key = dict(zip(facet_names, key_values, strict=True))
                timing.note(
                    "panel %d/%d (%s): %d row(s)",
                    position,
                    len(groups),
                    ", ".join(str(v) for v in key.values()) or "unfaceted",
                    len(group),
                )
                if summarize_nested:
                    panel_frame = reducer.summarize_series(
                        group, spec, roles, index_column, table
                    )
                else:
                    panel_frame = _panel_frame(
                        group,
                        spec,
                        table,
                        shape,
                        x_layers,
                        color,
                        index_column,
                        series_layers=series_layers,
                        unit_layers=unit_layers,
                    )
                panels.append(
                    Panel(
                        frame=panel_frame,
                        key=key,
                        # The panel's OWN limits, from the figure's key plus its
                        # own facet values: the scope decides which of those two
                        # actually separate anything. A per-panel override
                        # (matched on the facet values alone) beats both.
                        y_limits=limits_for(
                            y_limits or {},
                            {**figure_key, **key},
                            y_scope or [],
                            spec.y_axis,
                            override_for(spec, key),
                        ),
                    )
                )

        if spec.panel_overrides:
            _log_panel_overrides(spec, panels, figure_key)

        sample_color = overlay_color(spec, overlay) if overlay_frame is not None else None
        if overlay_frame is not None:
            with timing.phase("sample_panels", extra=f"{len(panels)} panel(s)"):
                _attach_overlay(
                    panels,
                    overlay_frame,
                    facet_names,
                    table,
                    spec,
                    x_layers,
                    color,
                    overlay.shown,
                    sample_color,
                    # On a spaghetti a point belongs to a LINE, not a tick:
                    # the marks' own series id, recomposed on the overlay rows.
                    line_layers=(
                        [*unit_layers, *series_layers]
                        if spec.kind is PlotKind.SPAGHETTI
                        else []
                    ),
                )

        # A histogram's panels become bar tables, over ONE set of edges for
        # the whole figure (`bins`); their y range is the bars'.
        figure_bins = None
        if spec.kind is PlotKind.HISTOGRAM and shape is not Shape.MATRIX_2D:
            with timing.phase("histogram", extra=f"{len(panels)} panel(s)"):
                figure_bins, bin_notes = _bin_panels(
                    panels, spec, table, color, y_scope or [], facet_names
                )
                continuous_notes.extend(bin_notes)
        # A KDE's panels become curve tables (`kde.curve_table`), one per colour
        # level; their y range is the curves'.
        kde_range = None
        if spec.kind is PlotKind.KDE and shape is not Shape.MATRIX_2D:
            with timing.phase("kde", extra=f"{len(panels)} panel(s)"):
                kde_range, curve_notes = _kde_panels(
                    panels, spec, table, color, y_scope or [], facet_names
                )
                continuous_notes.extend(curve_notes)
        # "Show sample" on a histogram / KDE is a RUG (`roles.overlay_is_rug`):
        # the overlay rows become ticks along x, over the axis just decided.
        rug_scale: dict = {}
        if overlay_frame is not None and overlay_is_rug(spec):
            with timing.phase("rug", extra=f"{len(panels)} panel(s)"):
                rug_scale = _rug_panels(panels, spec, table, color, figure_bins, kde_range)

        if summarize_nested:
            # The transport stride, over the SUMMARY rows of the whole figure —
            # the same figure-level stride `_downsample` applies, now after the
            # statistics rather than before them.
            original_rows = sum(len(panel.frame) for panel in panels)
            if max_points is not None and original_rows > max_points:
                with timing.phase("downsample", extra=f"{original_rows} summary row(s)"):
                    stride = max(1, original_rows // max_points)
                    for panel in panels:
                        panel.frame = panel.frame.iloc[::stride].reset_index(drop=True)
                    Log.warn(
                        "downsampled %d summary row(s) to %d for transport (stride=%d)",
                        original_rows,
                        sum(len(panel.frame) for panel in panels),
                        stride,
                        layer=LAYER,
                    )

        with timing.phase("grid_layout"):
            n_rows, n_cols, row_labels, col_labels, layout_notes = _assign_grid(
                panels, spec.facet
            )

            dash_layers = [name for name in series_layers if name != color]
            lines = spec.kind in (PlotKind.LINE, PlotKind.BAND)
            shade_styles: dict[str, float] = {}
            shade_key: str | None = None
            shade_label: str | None = None
            shading = lines and spec.figure_level is not None
            dash_styles = _dash_styles(panels) if lines and not shading else {}
            if shading:
                # With a plot level the uncoloured layer is the deepest key,
                # drawn one mark each: told apart by SHADE (or not at all, mono),
                # never by dash (plan-plot-studio-layers-and-levels, Stage 4).
                ids = _dash_ids(panels)
                if LAYER_FACTOR in dash_layers:
                    # Rows sharing a panel, coloured by a schema key: shade
                    # tells trials apart, nothing tells the rows apart.
                    Log.warn(
                        "[shade] rows share a panel but are coloured by %r, so they "
                        "are drawn alike; colour by %s to tell them apart",
                        color, LAYER_FACTOR, layer=LAYER,
                    )
                shade_styles = (
                    _shade_styles(ids, list(reversed(dash_layers)), table)
                    if spec.shade == "gradient"
                    else {}
                )
                if shade_styles:
                    depths = table.factor_depths
                    keyed = [n for n in dash_layers if depths.get(n) is not None]
                    shade_key = max(keyed, key=lambda n: depths[n]) if keyed else None
                if shade_key is not None and shade_key in frame.columns:
                    present = set(frame[shade_key].astype(str))
                    ordered = [str(v) for v in table.factor(shade_key).levels if str(v) in present]
                    if len(ordered) > 1:
                        shade_label = f"{shade_key} {ordered[0]} \u2192 {ordered[-1]}"
                Log.debug(
                    "[shade] %s over %s: %d id(s) instead of dashes",
                    spec.shade, dash_layers, len(ids), layer=LAYER,
                )
            encoding = _encoding_for(
                spec.kind, color, shape, bool(series_layers or unit_layers),
                bool(dash_styles or shade_styles),
            )
            # What this figure's text reads as (`aliases`): merged once per
            # resolve, told here which factor plays which role. Checked before
            # anything is drawn: two levels that would read the same are refused.
            figure_text = (text or display_text(spec, table)).for_figure(
                x_layers=x_layers,
                color=color,
                sample_color=sample_color,
                # Outermost first, the order dash ids are composed in.
                dash_layers=list(reversed(dash_layers)) if dash_styles else [],
            )
            check_distinct(
                figure_text,
                table,
                [*x_layers, color, sample_color, *dash_layers, *facet_names, *figure_key],
            )
            labels = _labels_for(
                spec, table, x_layers, color, index_column, figure_key,
                dash_layers=dash_layers if dash_styles else [],
                sample_color=sample_color,
                text=figure_text,
                comparison=comparison,
            )

            # A nested axis is composed once, here, from labels only — so both
            # renderers draw the same brackets and codegen can replay the result
            # instead of re-deriving it (same bargain as plan_layout).
            # Its TEXT is aliased; its `order` (the keys marks are placed by) is not.
            x_axis = (
                _x_axis_levels(
                    panels, table, x_layers, axis_frame, spec.show_missing_levels
                )
                if x_layers
                else None
            )
            x_plan = figure_text.x_plan(x_axis.plan) if x_axis and x_axis.plan else None
            if x_axis is not None and x_axis.missing:
                Log.info(
                    "x axis: %d level(s) of the plot have no data in this figure "
                    "(%s): %s",
                    len(x_axis.missing),
                    "drawn as empty ticks"
                    if spec.show_missing_levels
                    else "left off the axis (show_missing_levels=False)",
                    _describe_missing(x_axis.missing),
                    layer=LAYER,
                )

        # A regression's lines: one fit per colour level (or pooled) per
        # panel, through the panel's own points (`fits`). After the figure's
        # text exists, which names the levels in the annotation.
        if spec.kind is PlotKind.REGRESSION:
            with timing.phase("regression", extra=f"{len(panels)} panel(s)"):
                continuous_notes.extend(
                    _fit_panels(panels, spec, table, color, figure_text)
                )
        layout_notes = [*layout_notes, *continuous_notes]

        with timing.phase("omissions"):
            omission_report = _omissions(
                spec, table, figure_key, raw_frame, sample_frame, records_frame, figure_bins
            )

        # The FIGURE's limits: the panels' own, when they all agree. Not a
        # second computation — every consumer that reads one number per figure
        # (the GUI, `render.base.shared_y_limits`) has to get the same answer
        # the panels got, and `None` here now means "the panels differ", which
        # is exactly when a renderer must stop sharing an axis.
        figure_limits = _figure_limits(panels)
        color_order = _level_order(table, color, [p.frame for p in panels], COLOR) if color else None
        if color and roles.get(color) is Role.ITERATE and table.has_factor(color):
            # Painted by a key that makes the figures: every figure holds one
            # level, so the palette runs over ALL the key's levels, and a
            # level keeps its colour from one figure to the next.
            color_order = list(table.factor(color).levels) or color_order
            Log.debug("[colour] %s makes the figures: palette over its %d level(s)", color, len(color_order), layer=LAYER)

        # The overlay's join decision and offsets, once per FIGURE (see
        # ResolvedPlot.sample_offsets): a subject keeps its place in every panel.
        join = overlay_join(spec, roles, table, overlay) if overlay_frame is not None else None
        # Once per figure, like the offsets themselves: on a spaghetti the
        # marks are points on lines spread over the tick, so an overlay point
        # must stay inside its own line's gap (`spaghetti.overlay_offsets`).
        line_offsets = (
            _spaghetti_offsets(panels) if spec.kind is PlotKind.SPAGHETTI else {}
        )
        sample_offsets = (
            _overlay_offsets(panels, max(len(line_offsets), 1))
            if overlay_frame is not None
            else {}
        )
        # The overlay's own palette order, figure-wide (see
        # ResolvedPlot.sample_color_order): read off the panels' SAMPLE
        # frames the way color_order reads off their mark frames.
        sample_color_order = (
            _level_order(
                table,
                sample_color,
                [p.sample for p in panels if p.sample is not None],
                SAMPLE_COLOR,
            )
            if sample_color
            else None
        )
        if sample_color:
            from ..render.base import SAMPLE_PALETTE

            Log.info(
                "sample overlay coloured by %r: %d level(s)%s",
                sample_color,
                len(sample_color_order or []),
                " — joined across colour levels" if join is not None and join.join else "",
                layer=LAYER,
            )
            if len(sample_color_order or []) > len(SAMPLE_PALETTE):
                Log.warn(
                    "%d %s level(s) share %d overlay colours — colours will repeat; "
                    "filter the locations or separate panels to tell them apart",
                    len(sample_color_order or []),
                    sample_color,
                    len(SAMPLE_PALETTE),
                    layer=LAYER,
                )
        elif color and join is not None and join.join:
            from ..render.base import SAMPLE_CROSS_LINE_COLOR

            # Why the lines are grey: in the marks' colour a line that spans
            # the coloured layer has no one colour (render.base.sample_runs).
            Log.info(
                "sample overlay in the marks' colour (%r): each point its mark's colour; "
                "a line crossing %r levels is drawn in %s",
                color,
                color,
                SAMPLE_CROSS_LINE_COLOR,
                layer=LAYER,
            )

        resolved = ResolvedPlot(
            kind=spec.kind,
            panels=panels,
            encoding=encoding,
            labels=labels,
            spec=spec,
            figure_key=figure_key,
            x_order=(
                list(x_plan.order)
                if x_plan
                else (
                    x_axis.order
                    if x_axis is not None
                    else _unlabelled_x_order(panels)
                )
            ),
            x_plan=x_plan,
            missing_x=[
                MISSING_X_JOIN.join(values)
                for values in (x_axis.missing if x_axis is not None else [])
            ],
            x_layers=list(x_layers),
            color_factor=color,
            color_order=color_order,
            grid_rows=n_rows,
            grid_cols=n_cols,
            row_labels=row_labels,
            col_labels=col_labels,
            layout_notes=layout_notes,
            y_limits=figure_limits,
            y_scope=list(y_scope or []),
            # The figure's own ITERATE keys (fan-out order) then its facets:
            # the factors a y-limit scope may name, as RESOLVED — a defaulted
            # iterate or facet is in here and not in `spec.roles`.
            panel_factors=[*figure_key.keys(), *facet_names],
            downsampled_from=(
                original_rows if max_points and original_rows > max_points else None
            ),
            series_offsets=line_offsets,
            dash_styles=dash_styles,
            shade_styles=shade_styles,
            shade_key=shade_key,
            shade_label=shade_label,
            caption=role_caption(
                roles, figure_level=spec.figure_level, color=color, shade=shade_key,
                only_where=[
                    pair.text_as(table.display_of)
                    for pair in filter_steps(spec).of_type(MatchKeys)
                ],
                display=table.display_of,
            ),
            sample_shown=list(overlay.shown) if overlay_frame is not None else [],
            # The names in a series id, in the order it is composed: a
            # summary's id is its series layers, a drawn record's also has
            # the units (one polyline each) innermost.
            series_keys=list(
                reversed(series_layers if summarize_nested else [*unit_layers, *series_layers])
            ),
            sample_join=bool(join.join) if join is not None else False,
            sample_join_reason=join.reason if join is not None else "",
            sample_offsets=sample_offsets,
            text=figure_text,
            # The colour pins (`colors`), told which factor paints the marks
            # and which the overlay; `render.base.palette_for` reads them.
            colors=(colors or mark_colors(spec, table)).for_figure(
                color=color, sample_color=sample_color
            ),
            labelable=labelable(
                figure_text,
                table,
                measures=_aliasable_measures(spec),
                factors=[
                    *((name, "x axis") for name in x_layers),
                    (color, "colour"),
                    (sample_color, "sample colour"),
                    *((name, "dash") for name in dash_layers),
                    *((name, "panels") for name in facet_names),
                    *((name, "figures") for name in figure_key),
                ],
            ),
            sample_color=sample_color,
            sample_color_order=list(sample_color_order or []),
            comparison=(
                comparison_meta(comparison, comparison_outcome)
                if comparison is not None
                else None
            ),
            # This figure's own steps, in the order applied: the collapse
            # chain's pre passes, the comparison, the final passes. The plan's
            # shared steps go in front once the figure is built
            # (`_with_plan_steps`).
            reduction=ReductionPlan(
                (
                    *collapse_passes(steps.pre, spec, table, index_column),
                    *((comparison,) if comparison is not None else ()),
                    *collapse_passes(steps.final, spec, table, index_column),
                )
            ),
            bins=figure_bins,
            kde_range=kde_range,
            rug_scale=rug_scale,
            omissions=omission_report,
        )
        # Which difference bars land on which panel, once per figure, so a bar
        # that draws nowhere is explained in scistack.log (diffbars D3).
        log_difference_bars(resolved)
        if resolved.spec.stat_marks.wanted and resolved.spec.derived is None and not resolved.spec.difference_bars:
            Log.info(
                "stat_marks ask for test results but none were supplied; "
                "scistackstats.marks.marks_for supplies them (via diffbars.with_derived)",
                layer=LAYER,
            )
        return resolved


def _category_positions(plan: "_Plan") -> list[str] | None:
    """The categories a VALUE-mode text measure's y positions stand for
    (``categorical``), or None when the y axis is numeric."""
    from ..model.spec import CategoricalStat

    info = plan.table.measure(plan.spec.y_measure)
    if info.categorical is not CategoricalStat.VALUE:
        return None
    return [str(level) for level in info.levels]


def _attach_references(figure: ResolvedPlot, group: pd.DataFrame, plan: "_Plan") -> None:
    """Each panel's axis lines (``PlotSpec.references``; ``reduce.reference``,
    the one owner), from the figure's own rows before reduction. A reference
    that cannot be drawn is logged with its reason and skipped."""
    spec, table = plan.spec, plan.table
    if not spec.references:
        return
    from .reference import reference_colours, reference_marks, reference_problem

    figure.reference_colors = reference_colours(spec, table, figure.colors)
    layers = grouping_layers(spec, table, plan.roles, spec.kind)
    color = layers.color if layers.color in group.columns else None
    # Outermost first: how the marks' `__dash` id is composed (`_series_key`).
    uncoloured = list(
        reversed([n for n in layers.series if n != color and n in group.columns])
    )
    for ref in spec.references:
        problem = reference_problem(spec, table, ref)
        if problem is not None:
            Log.warn("[reference] %s not drawn: %s", ref.variable, problem, layer=LAYER)
            continue
        keys = table.measure(ref.variable).keys
        for panel in figure.panels:
            rows = group
            for name, value in panel.key.items():
                if name in rows.columns:
                    rows = rows[rows[name].astype(str) == str(value)]
            marks = reference_marks(spec, rows, ref, color=color, uncoloured=uncoloured, keys=keys)
            panel.references.extend(marks)
        Log.debug(
            "[reference] %s on %s: %s line(s) over %d panel(s)",
            ref.variable, ref.axis,
            [len(p.references) for p in figure.panels], len(figure.panels), layer=LAYER,
        )


def _attach_categories(figure: ResolvedPlot, plan: "_Plan") -> None:
    """A category y axis onto one figure: the category text each y position
    stands for, read by every renderer for the tick labels. A log axis is
    inert with the reason (a position is not a quantity)."""
    categories = _category_positions(plan)
    if categories is None:
        return
    figure.y_categories = categories
    if figure.spec.style.log_y:
        reason = "A log y axis does not apply to categories; drawn linear."
        figure.spec = replace(figure.spec, style=replace(figure.spec.style, log_y=False))
        figure.layout_notes = [*figure.layout_notes, reason]
        Log.info("categorical: %s", reason, layer=LAYER)
    Log.debug(
        "categorical: y axis of %d categor(ies) %s", len(categories), categories[:8], layer=LAYER
    )


def _attach_temporal(figure: ResolvedPlot, plan: "_Plan") -> None:
    """A datetime y axis onto one figure (``plan.temporal``, decided by
    ``temporal.apply_temporal``): the axis the renderers draw, the zone in the
    y title (unless the user wrote the title), and a log axis made inert with
    the reason — a datetime cannot be logarithmic, and refusing would lose a
    style the user may want back for another variable."""
    # A datetime x measure (an x-y plot): its own axis along x, the zone in
    # the x title. A log x is already inert on a regression; on a scatter /
    # line it is turned off here, as a datetime y's is.
    x_axis = plan.temporal_x
    if x_axis is not None and figure.spec.x_measure is not None:
        figure.temporal_x = x_axis
        if figure.spec.style.x_label is None and figure.labels.x:
            figure.labels = replace(figure.labels, x=figure.labels.x + x_axis.title_suffix)
        if figure.spec.style.log_x:
            figure.spec = replace(figure.spec, style=replace(figure.spec.style, log_x=False))
            figure.layout_notes = [*figure.layout_notes, LOG_REASON]
            Log.info("temporal: log x axis ignored — %s", LOG_REASON, layer=LAYER)
        Log.info("temporal: x measure %r on a date axis", figure.spec.x_measure, layer=LAYER)

    axis = plan.temporal
    if axis is None:
        return
    if figure.kind in UNIVARIATE_KINDS:
        # The datetime measure is binned (or smoothed) ALONG X; y counts it.
        figure.temporal_x = axis
        if figure.spec.style.x_label is None and figure.labels.x:
            figure.labels = replace(figure.labels, x=figure.labels.x + axis.title_suffix)
        Log.info("temporal: histogram of a datetime — bins along a date x axis", layer=LAYER)
        return
    if figure.comparison is not None:
        # A difference of datetimes is a DURATION (hours, compare._duration_
        # scale): a number axis, titled by the comparison. Not a date axis.
        Log.info("temporal: compared to reference — y is a duration in hours", layer=LAYER)
    else:
        figure.temporal = axis
        if figure.spec.style.y_label is None and figure.labels.y:
            figure.labels = replace(figure.labels, y=figure.labels.y + axis.title_suffix)
    if figure.spec.style.log_y:
        figure.spec = replace(figure.spec, style=replace(figure.spec.style, log_y=False))
        figure.layout_notes = [*figure.layout_notes, LOG_REASON]
        Log.info("temporal: log y axis ignored — %s", LOG_REASON, layer=LAYER)


def _bin_panels(
    panels: list[Panel],
    spec: PlotSpec,
    table: LongTable,
    color: str | None,
    y_scope: list[str],
    facet_names: list[str],
) -> tuple[Any, list[str]]:
    """Replace each panel's frame with its bars (``bins.bin_table``).

    The edges are decided ONCE over every panel's values (``bins.bin_edges``,
    the figure's ``ResolvedPlot.bins``). The y range is the bars': figure-wide
    — every panel on one count axis — unless the y-limit scope names a facet,
    when each panel gets its own; a pinned end (``y_axis``, a per-panel
    override) wins as everywhere else. Returns ``(BinEdges, notes)``.
    """
    from .bins import bin_edges, bin_table, histogram_limits

    temporal = table.measure(spec.y_measure).temporal
    values = [
        panel.frame[Y].to_numpy(dtype=float)
        for panel in panels
        if Y in panel.frame.columns and not panel.frame.empty
    ]
    edges = bin_edges(
        np.concatenate(values) if values else np.array([], dtype=float),
        spec.histogram,
        temporal=temporal,
    )
    color_order = (
        _level_order(table, color, [p.frame for p in panels], COLOR) if color else []
    ) or []
    for panel in panels:
        panel.frame = bin_table(
            panel.frame,
            edges,
            spec.histogram,
            value=Y,
            color=COLOR if color else None,
            color_order=list(color_order),
        )

    per_panel = any(name in facet_names for name in y_scope)
    tops = [float(panel.frame[Y].max()) if not panel.frame.empty else 0.0 for panel in panels]
    shared = histogram_limits(tops)
    for panel, top in zip(panels, tops, strict=True):
        computed = histogram_limits([top]) if per_panel else shared
        panel.y_limits = limits_for(
            {(): computed}, {}, [], spec.y_axis, override_for(spec, panel.key)
        )
    Log.info(
        "histogram: %d panel(s), %s y range%s, stat=%s, %s",
        len(panels),
        "per-panel" if per_panel else "one shared",
        "" if per_panel else f" {shared[0]:g}..{shared[1]:g}",
        spec.histogram.stat,
        spec.histogram.multiple,
        layer=LAYER,
    )
    return edges, list(edges.notes)


def _rug_panels(
    panels: list[Panel],
    spec: PlotSpec,
    table: LongTable,
    color: str | None,
    figure_bins: Any,
    kde_range: tuple[float, float] | None,
) -> dict:
    """Turn each panel's "Show sample" rows into its rug (``bins.rug_tables``)
    and clear ``Panel.sample``, which the point overlay would draw. The axis
    is the figure's own (a histogram's slots, a KDE's curves). Returns the
    darkest count per colour level (``ResolvedPlot.rug_scale``)."""
    from .bins import rug_tables

    x_range = figure_bins.x_range() if figure_bins is not None else kde_range
    color_order = (
        _level_order(table, color, [p.frame for p in panels], COLOR) if color else []
    ) or []
    frames, tops = rug_tables(
        [panel.sample for panel in panels],
        figure_bins,
        x_range,
        value=Y,
        color=COLOR if color else None,
        color_order=list(color_order),
    )
    for panel, frame in zip(panels, frames, strict=True):
        panel.rug = frame
        panel.sample = None
    return tops


def _omissions(
    spec: PlotSpec,
    table: LongTable,
    figure_key: dict[str, Any],
    raw: pd.DataFrame | None,
    sample: pd.DataFrame | None,
    records: pd.DataFrame | None,
    figure_bins: Any,
):
    """This figure's "Not plotted" report (``omissions``, the owner of every
    reason): ``raw`` / ``sample`` are the rows going into and out of the
    collapse chain (scalar figures), ``records`` a 1-D figure's records
    before they are exploded or summarised. Logged once per figure."""
    from . import omissions as om

    columns = (
        sample.columns if sample is not None else records.columns if records is not None else []
    )
    keys = [
        name
        for name in dict.fromkeys([*table.schema_levels, *table.factor_names])
        if name in columns
    ]
    measures = [spec.y_measure, *([spec.x_measure] if spec.x_measure else [])]
    custom = spec.kind is PlotKind.CUSTOM
    items: list = []
    drawn = 0
    if sample is not None:
        # A histogram with its NaN bar shown DRAWS its NaNs (`bins`).
        nan_drawn = figure_bins is not None and figure_bins.nan
        empty = [] if nan_drawn else om.no_value(sample, measures, keys)
        items.extend(empty)
        lost_rows = len({tuple(sorted(i.keys.items())) for i in empty})
        outside: list = []
        if figure_bins is not None and figure_bins.edges and not custom:
            from .bins import _source_function

            regular = _source_function("_scistack_regular")
            outside = om.outside_range(
                sample,
                spec.y_measure,
                keys,
                figure_bins.edges[0],
                figure_bins.edges[-1],
                lambda values: regular(values, figure_bins.exact),
            )
            items.extend(outside)
        if raw is not None and not custom:
            for measure in measures:
                items.extend(om.partly_averaged(raw, sample, measure, keys))
        cell_nans = table.cell_nans
        if cell_nans is not None and not cell_nans.empty and not custom:
            # A collapsed 1-D measure: records averaged over fewer elements
            # than their cell holds. Their own location (every key the record
            # has), not the sample's: the record is what holds the NaNs.
            record_keys = [
                name
                for name in dict.fromkeys([*table.schema_levels, *table.factor_names])
                if name in cell_nans.columns
            ]
            items.extend(
                om.cell_nans(
                    apply_filters(cell_nans, spec),
                    figure_key,
                    spec.y_measure,
                    record_keys,
                    str(spec.cell_statistic),
                )
            )
        drawn = max(len(sample) - lost_rows - len(outside), 0)
    elif records is not None:
        if not custom:
            items.extend(om.nan_elements(records, spec.y_measure, keys))
        drawn = len(records)
    absent = table.absent
    if absent is not None and not absent.empty:
        items.extend(om.no_record(apply_filters(absent, spec), figure_key, spec.y_measure))
    report = om.OmissionReport(drawn=drawn, items=items)
    om.log_report(report, _figure_label(figure_key))
    return report


def _kde_panels(
    panels: list[Panel],
    spec: PlotSpec,
    table: LongTable,
    color: str | None,
    y_scope: list[str],
    facet_names: list[str],
) -> tuple[Any, list[str]]:
    """Replace each panel's frame with its curves (``kde.curve_table``).

    The y range is the curves': figure-wide unless the y-limit scope names a
    facet, when each panel gets its own; a pinned end wins as everywhere
    else. The x range is the curves' extent over every panel
    (``ResolvedPlot.kde_range``). Returns ``(x range, notes)``.
    """
    from .kde import curve_table, density_limits, log_curves, x_range

    color_order = (
        _level_order(table, color, [p.frame for p in panels], COLOR) if color else []
    ) or []
    notes: list[str] = []
    for panel in panels:
        panel.frame, panel_notes = curve_table(
            panel.frame,
            spec.kde,
            value=Y,
            color=COLOR if color else None,
            color_order=list(color_order),
        )
        notes.extend(note for note in panel_notes if note not in notes)

    per_panel = any(name in facet_names for name in y_scope)
    tops = [float(panel.frame[Y].max()) if not panel.frame.empty else 0.0 for panel in panels]
    shared = density_limits(tops)
    for panel, top in zip(panels, tops, strict=True):
        computed = density_limits([top]) if per_panel else shared
        panel.y_limits = limits_for(
            {(): computed}, {}, [], spec.y_axis, override_for(spec, panel.key)
        )
    log_curves(len(panels), spec.kde, notes)
    return x_range([panel.frame for panel in panels]), notes

def _fit_panels(
    panels: list[Panel],
    spec: PlotSpec,
    table: LongTable,
    color: str | None,
    text: DisplayText,
) -> list[str]:
    """One or more fitted lines per panel (``fits.panel_fits``) onto
    ``Panel.fits``; returns the notes for fits that could not be made."""
    from .fits import panel_fits

    color_order = (
        _level_order(table, color, [p.frame for p in panels], COLOR) if color else []
    ) or []
    notes: list[str] = []
    for panel in panels:
        if panel.frame.empty:
            continue
        panel.fits, panel_notes = panel_fits(
            panel.frame,
            spec.regression,
            x=X,
            y=Y,
            color=COLOR if color else None,
            color_order=list(color_order),
            label_of=text.color_level,
            panel=text.panel_title(panel.key) if panel.key else "",
        )
        notes.extend(panel_notes)
    return notes


def _dash_ids(panels: list[Panel]) -> list[str]:
    """The uncoloured series ids across the WHOLE figure, in natural order:
    what a dash style (or, with a plot level, a shade) is assigned to."""
    ids: set[str] = set()
    for panel in panels:
        if DASH in panel.frame.columns and not panel.frame.empty:
            ids.update(str(v) for v in panel.frame[DASH].dropna().unique())
    return sorted(ids, key=natural_sort_key)


def _dash_styles(panels: list[Panel]) -> dict[str, str]:
    """One dash style per uncoloured series id across the WHOLE figure, in
    natural order of the ids, cycling through ``DASH_CYCLE``. Figure-wide so
    a subject keeps its dash in every panel and every colour. Warns past the
    cycle: seven dashed lines are not distinguishable, and Separate panels is
    the honest fix."""
    ordered = _dash_ids(panels)
    styles = {sid: DASH_CYCLE[i % len(DASH_CYCLE)] for i, sid in enumerate(ordered)}
    if len(ordered) > len(DASH_CYCLE):
        Log.warn(
            "%d uncoloured series share %d dash styles — lines will repeat a "
            "style; give the layer Separate panels or a colour to tell them apart",
            len(ordered),
            len(DASH_CYCLE),
            layer=LAYER,
        )
    return styles


def _shade_styles(ids: list[str], layers: list[str], table: LongTable) -> dict[str, float]:
    """``{shade id: fraction}`` from 0 (lightest) to 1 (the colour itself).

    ``layers`` are the uncoloured series layers, outermost first, as the ids
    are composed (``SERIES_SEPARATOR``). The SHADE key is the deepest schema
    key among them (trial); its position in its DECLARED order sets the
    fraction, so a gradient follows the schema, never a text sort, and a
    second uncoloured layer (``Variant``: two rows sharing a panel) does not
    stretch the ramp. Without a schema key the ids' natural order is used.
    """
    depths = table.factor_depths
    keyed = [(i, n) for i, n in enumerate(layers) if depths.get(n) is not None]
    if not keyed:
        ordered = list(ids)
        if len(ordered) <= 1:
            return {sid: 1.0 for sid in ordered}
        return {sid: i / (len(ordered) - 1) for i, sid in enumerate(ordered)}
    position, key = max(keyed, key=lambda pair: depths[pair[1]])
    present = set()
    parts = {}
    for sid in ids:
        pieces = sid.split(SERIES_SEPARATOR) if len(layers) > 1 else [sid]
        value = pieces[position] if position < len(pieces) else sid
        parts[sid] = value
        present.add(value)
    declared = [str(v) for v in table.factor(key).levels if str(v) in present]
    declared += sorted(present - set(declared), key=natural_sort_key)
    span = max(len(declared) - 1, 1)
    if len(declared) == 1:
        return {sid: 1.0 for sid in ids}
    return {sid: declared.index(parts[sid]) / span for sid in ids}


def _spaghetti_offsets(panels: list[Panel]) -> dict[str, float]:
    """One offset per series across the WHOLE figure (see ResolvedPlot)."""
    ids: set[str] = set()
    for panel in panels:
        if SERIES in panel.frame.columns and not panel.frame.empty:
            ids.update(str(v) for v in panel.frame[SERIES].unique())
    offsets = series_offsets(ids)
    Log.debug(
        f"[spaghetti] {len(offsets)} series offset across "
        f"{len(panels)} panel(s): "
        + ", ".join(f"{k}={v:+.3f}" for k, v in list(offsets.items())[:8])
        + (" …" if len(offsets) > 8 else "")
    )
    return offsets


# ---------------------------------------------------------------------------
# "Show sample": the overlay
# ---------------------------------------------------------------------------


def _plan_overlay(
    spec: PlotSpec,
    roles: dict[str, Role],
    table: LongTable,
    shape: Shape,
    explode: bool,
) -> OverlaySteps | None:
    """The overlay chain for this figure, or None when none is drawn.

    ``roles.overlay_unavailable`` is the one statement of what an overlay
    needs; an exploded 1-D figure never qualifies (its shape is not scalar),
    and the check is repeated here only so the figure path cannot drift from
    the capability report's answer.
    """
    if not spec.show_sample or explode:
        return None
    reason = overlay_unavailable(spec, roles, shape, categorical_mode(spec, table))
    if reason is not None:
        Log.debug("show_sample %s: no overlay — %s", spec.show_sample, reason, layer=LAYER)
        return None
    return overlay_steps(spec, roles, table)


def _attach_overlay(
    panels: list[Panel],
    overlay_frame: pd.DataFrame,
    facet_names: list[str],
    table: LongTable,
    spec: PlotSpec,
    x_layers: list[str],
    color: str | None,
    shown: list[str],
    sample_color: str | None = None,
    line_layers: list[str] = (),
) -> None:
    """Split the overlay rows into the panels the marks were split into and
    give each panel its ``sample`` frame (:func:`_overlay_frame`)."""
    if facet_names:
        by_key = {
            tuple(key_values): group
            for key_values, group in _ordered_groups(overlay_frame, facet_names, table)
        }
    else:
        by_key = {(): overlay_frame}
    for panel in panels:
        group = by_key.get(tuple(panel.key.get(name) for name in facet_names))
        if group is None or group.empty:
            # A panel whose overlay rows all filtered to nothing: no points,
            # not an error — the marks are still drawn.
            panel.sample = _overlay_frame(
                overlay_frame.iloc[:0], spec, x_layers, color, shown, sample_color, line_layers
            )
            continue
        panel.sample = _overlay_frame(
            group, spec, x_layers, color, shown, sample_color, line_layers
        )
        # Runs per identity: >1 means the brackets split a subject's line —
        # the span rule at work; 1 everywhere means a flat axis.
        runs = panel.sample.groupby([SERIES, RUN], sort=False).ngroups
        Log.debug(
            "sample overlay: %d point(s) in panel %s; %d run(s) over %d identity(ies), "
            "span=%r brackets=%s",
            len(panel.sample),
            panel.title or "unfaceted",
            runs,
            panel.sample[SERIES].nunique(),
            x_layers[-1] if x_layers else None,
            list(x_layers[:-1]),
            layer=LAYER,
        )


def _overlay_frame(
    group: pd.DataFrame,
    spec: PlotSpec,
    x_layers: list[str],
    color: str | None,
    shown: list[str],
    sample_color: str | None = None,
    line_layers: list[str] = (),
) -> pd.DataFrame:
    """The overlay's tidy frame: the SAME ``__x`` / ``__color`` the marks use
    (so a renderer places a point by the mark's own position and paints it
    the mark's colour), the value, a ``__series`` id from the shown keys
    (outermost first, like every other composed id) and the shown key columns
    themselves for hover. ``__sample_color`` (``sample_color``, a shown key)
    is the point's OWN colour level, beside the mark's — see
    ``resolved.SAMPLE_COLOR``. On a spaghetti, ``__line`` (``line_layers``:
    the marks' units + lines layer, innermost first — ``GroupingLayers.identity``)
    is the id of the line the point sits on, composed exactly as the marks'
    ``__series`` is (``_series_key``) so ``series_offsets`` finds it.
    ``__run`` (``resolved.RUN``) is the bracket layers — ``x_layers``
    minus the innermost — plus that line, composed: a joined line spans the
    innermost tick only, so the renderers draw one polyline per
    ``(__series, __run)``."""
    out = pd.DataFrame(index=group.index)
    if len(x_layers) > 1:
        out[X] = _composed_key(group, x_layers, LEAF_SEPARATOR)
    elif x_layers:
        out[X] = group[x_layers[0]].values
    else:
        out[X] = UNLABELLED_X
    out[Y] = coerce_numeric(group[spec.y_measure])
    if color:
        out[COLOR] = group[color].values
    present = [name for name in shown if name in group.columns]
    out[SERIES] = _composed_key(group, present, SERIES_SEPARATOR) if present else ""
    for name in present:
        out[name] = group[name].values
    if sample_color and sample_color in group.columns:
        out[SAMPLE_COLOR] = group[sample_color].values
    if line_layers:
        out[SAMPLE_LINE] = _series_key(group, list(line_layers))
    out[RUN] = _run_key(group, x_layers, list(line_layers))
    return out.dropna(subset=[Y]).reset_index(drop=True)


def _run_key(
    group: pd.DataFrame, x_layers: list[str], line_layers: list[str]
) -> "np.ndarray | str":
    """``resolved.RUN`` for overlay rows: the bracket layers (every
    tick above the innermost, outermost first — ``GroupingLayers.brackets``)
    and, on a spaghetti, the line the point sits on (``line_layers``,
    innermost first, reversed like ``_series_key``), composed with
    ``LEAF_SEPARATOR``. ``""`` when nothing splits the runs, so a groupby on
    it is a no-op rather than a missing column."""
    brackets = list(x_layers[:-1])
    parts = [*brackets, *reversed([name for name in line_layers if name in group.columns])]
    if not parts:
        return ""
    return _composed_key(group, parts, LEAF_SEPARATOR)


def _overlay_offsets(panels: list[Panel], n_slots: int) -> dict[str, float]:
    """One offset per overlay identity across the WHOLE figure, inside its
    mark (``spaghetti.overlay_offsets``): the whole tick, or one line's
    share of it on a spaghetti (``n_slots`` = the number of lines)."""
    ids: set[str] = set()
    for panel in panels:
        if panel.sample is not None and not panel.sample.empty:
            ids.update(str(v) for v in panel.sample[SERIES].unique())
    offsets = overlay_offsets(ids, n_slots)
    Log.debug(
        "sample overlay: %d identity offset(s) across %d panel(s), %d slot(s)",
        len(offsets),
        len(panels),
        n_slots,
        layer=LAYER,
    )
    return offsets


def _panel_frame(
    group: pd.DataFrame,
    spec: PlotSpec,
    table: LongTable,
    shape: Shape,
    x_layers: list[str],
    color: str | None,
    index_column: str | None,
    series_layers: list[str] = (),
    unit_layers: list[str] = (),
) -> pd.DataFrame:
    """Build the canonical ``__x``/``__y``/… frame the renderers consume.

    ``x_layers`` are the tick layers in drawing order (outermost first) and
    ``series_layers`` the series-identity layers — both already read off the
    grouping list by ``roles.grouping_layers`` for this kind; ``unit_layers``
    the sample keys a line kind draws one polyline each for
    (``GroupingLayers.units``). The rows arriving here are what the collapse
    chain left: the sample.
    """
    y_measure = spec.y_measure
    x_factor = x_layers[0] if x_layers else None

    if shape is Shape.MATRIX_2D:
        return reducer_for(table).matrix_mean(group, y_measure)
    if spec.kind is PlotKind.HEATMAP:
        return _grid_frame(group, spec, table)

    out = pd.DataFrame(index=group.index)

    # --- x --------------------------------------------------------------
    if spec.x_measure is not None:
        out[X] = coerce_numeric(group[spec.x_measure])
    elif shape is Shape.SERIES_1D and index_column and index_column in group.columns:
        out[X] = coerce_numeric(group[index_column])
    elif len(x_layers) > 1:
        # Nested axis: one position per COMBINATION of the layers, identified
        # by a composed key. The layer values stay as their own columns too, so
        # `plan_x_axis` can order them and the renderers can label the groups.
        out[X] = _composed_key(group, x_layers, LEAF_SEPARATOR)
        for name in x_layers:
            out[name] = group[name].values
    elif x_factor:
        out[X] = group[x_factor].values
    else:
        # No x at all: a single categorical position, matching the proof of
        # concept's "Observation" fallback when no tick factor was chosen.
        # `_unlabelled_x_order` reads this back as the axis' one level.
        out[X] = UNLABELLED_X

    out[Y] = coerce_numeric(group[y_measure])

    if color:
        out[COLOR] = group[color].values

    # --- layers drawing different marks ------------------------------------
    # One table, one reduction (`compiled`), but each layer draws its own
    # mark: the rows say which layer they are, and a line never joins rows
    # of two layers (the layer is part of every series id).
    kinds = set(spec.layer_kinds.values()) or {spec.kind}
    mixed = spec.layers_draw_differently and LAYER_FACTOR in group.columns
    if mixed:
        out[LAYER_ID] = group[LAYER_FACTOR].values
    lined = bool(kinds & {PlotKind.LINE, PlotKind.SPAGHETTI, PlotKind.BAND, PlotKind.CONNECTED})
    layer_series = [LAYER_FACTOR] if mixed and LAYER_FACTOR not in series_layers else []

    # --- one polyline / band / point set per leaf group -------------------
    # The series identity is the grouping's series layers and nothing else:
    # a factor that separates figures or panels is constant here, and one
    # that is collapsed is gone. (Spaghetti's offsets are computed per figure,
    # so a subject must carry the same id in every facet — which this gives
    # for free, where the old "every non-x factor" key did not.)
    if lined:
        # Units inside the grouping layers (`GroupingLayers.identity`): one
        # polyline per subject, within its group's colour and dash.
        out[SERIES] = _series_key(group, [*unit_layers, *series_layers, *layer_series])
    # A spaghetti polyline spans the innermost tick only: the brackets are
    # the run it stays inside (`resolved.RUN`; `render.base.series_runs`).
    if spec.kind is PlotKind.SPAGHETTI and len(x_layers) > 1:
        out[RUN] = _run_key(group, x_layers, [])
    # The uncoloured part of that identity gets a dash style (D4). Spaghetti
    # is left out: its lines are already one per level, joined by markers.
    if spec.kind in (PlotKind.LINE, PlotKind.BAND):
        uncoloured = [name for name in series_layers if name != color and name in group.columns]
        if uncoloured:
            out[DASH] = _series_key(group, uncoloured)

    if spec.kind is PlotKind.HISTOGRAM:
        # Kept: the histogram COUNTS its NaN values (`bins`' NaN slot), so they
        # reach `_bin_panels`, which never bins them.
        Log.debug(
            "histogram panel: %d NaN value(s) kept for the NaN slot",
            int(out[Y].isna().sum()), layer=LAYER,
        )
    else:
        out = out.dropna(subset=[Y])

    # --- summarize the sample into centre + error ------------------------
    if spec.kind in SUMMARY_KINDS:
        # Carry the nested axis's LAYER columns through the summary. They are a
        # function of the composed key, so grouping by them as well changes no
        # group — but without them `_summarize`'s `reset_index` returns three
        # columns and the layer values are gone, and `_x_axis_levels` (which
        # requires every layer to be present in a panel) then skips every panel
        # and composes an EMPTY axis: no order, no ticks, no brackets.
        #
        # That was the whole nested-x feature silently absent for exactly one
        # kind — bar — which is the kind people group bars with. Every existing
        # nested test used box, which does not summarize, so nothing caught it.
        out = _summarize(
            out,
            spec,
            color,
            carry=[n for n in [*x_layers, LAYER_ID] if n in out.columns],
            series=SERIES in out.columns,
        )

    if kinds & {PlotKind.LINE, PlotKind.BAND, PlotKind.CONNECTED}:
        # A connected scatter joins its points in x order, as a line does.
        out = out.sort_values(X, kind="stable")

    return out.reset_index(drop=True)


def _series_key(frame: pd.DataFrame, series_layers: list[str]) -> "np.ndarray | str":
    """The series id, composed **outermost first** — ``"01 | 1"``, subject
    then trial — so it reads like a path in a hover and a legend. The layers
    arrive innermost-first (the spec's order); this is the one reversal, and
    ``codegen`` composes ``_series`` the same way."""
    present = [name for name in series_layers if name in frame.columns]
    if not present:
        return ""
    return _composed_key(frame, list(reversed(present)), SERIES_SEPARATOR)


def _composed_key(
    frame: pd.DataFrame, columns: list[str], separator: str
) -> np.ndarray:
    """One string per row, composed from ``columns`` — **per distinct
    combination, never per row**.

    This is the identity of a polyline (which replicate is this sample part of?)
    and of a nested-x leaf (which combination of layers is this tick?). Both are
    categorical facts about the row's FACTORS, and a 1-D measure explodes into
    hundreds of thousands of samples that all share them: a 24-row frame of EMG
    traces becomes 8.9 million rows carrying 24 distinct answers.

    The previous implementation asked each row: ``group[cols].astype(str).agg("
    | ".join, axis=1)`` is a Python call **per row**, and the interactive path
    never paid it because ``_downsample`` runs first (20 015 rows instead of
    8 906 400). At full resolution — the save path, and only the save path — one
    figure took ~770s (scistack.log 2026-09-11, 1543s for two).

    So: factorize each column (one C-level hash pass), fold the codes together
    into a dense combination id, build the text ONCE per distinct combination,
    and take. The Python loop below runs over combinations — 24 of them, not 8.9
    million — and everything touching every row is a numpy/pandas primitive.

    The strings are identical to the join it replaces — by construction, since
    the text still comes from pandas' own ``astype(str)``, just applied to the
    levels. The one deliberate difference is a **missing** factor value, which
    the old form could not survive at all under pandas 3 (see below): here it is
    a level like any other (``use_na_sentinel=False``, rather than a -1 sentinel
    that would index the text backwards), named ``MISSING_LEVEL_TEXT``.
    """
    rows = len(frame)
    if not columns:
        return np.full(rows, "", dtype=object)

    # Dense combination id per row, rebuilt column by column. Re-factorizing
    # after each fold keeps the id in [0, distinct_so_far) — without it the
    # composed key is a product of level counts and overflows int64 on a wide
    # enough frame.
    combined = np.zeros(rows, dtype=np.int64)
    labels: list[str] = [""]

    for position, column in enumerate(columns):
        # The Series, not `.to_numpy()`: pandas factorizes an arrow-backed
        # string column in place, where materializing it as objects would build
        # 8.9 million Python strings on the way to counting 24 of them.
        codes, uniques = pd.factorize(frame[column], use_na_sentinel=False)
        width = max(len(uniques), 1)
        combined, keys = pd.factorize(combined * width + codes)

        # `.astype(str)`, not `str(value)` — on the LEVELS rather than the rows.
        # Delegating to pandas is what keeps the text identical to the join this
        # replaces for every dtype it renders differently from Python (a numpy
        # scalar, an extension dtype).
        #
        # Except for missing values, where there is nothing to be identical to:
        # pandas 3's `astype(str)` PRESERVES NA rather than writing "nan", so the
        # join this replaces raised `TypeError: sequence item: expected str` on
        # any factor column with a gap in it. A missing level is a level here.
        text = list(pd.Index(uniques).astype(str).fillna(MISSING_LEVEL_TEXT))
        labels = [
            text[code]
            if position == 0
            else labels[previous] + separator + text[code]
            for previous, code in (divmod(int(key), width) for key in keys)
        ]

    return np.asarray(labels, dtype=object)[combined]


def _grid_frame(group: pd.DataFrame, spec: PlotSpec, table: LongTable) -> pd.DataFrame:
    """One row holding a GRID heatmap: the mark statistic of the sample rows
    in every (column, row) cell of the two grouping layers
    (`roles.grid_layers`), as a matrix, with the levels it is laid out by.

    The statistic is the bar's (`aggregate.statistic`) over the same sample
    rows, so a cell of a count heatmap is the count bar of that pair and a
    cell of a % heatmap is the mean of its units' %s. A pair with no data is
    NaN — drawn blank, never as 0, which would claim a measurement.
    """
    columns, rows = grid_layers(spec, table)
    if columns is None or columns not in group.columns or rows not in group.columns:
        return pd.DataFrame({Z: []})
    values = coerce_numeric(group[spec.y_measure])
    work = pd.DataFrame(
        {"c": group[columns].values, "r": group[rows].values, "v": values.values}
    ).dropna(subset=["v"])
    if work.empty:
        return pd.DataFrame({Z: []})
    grouped = work.groupby(["r", "c"], sort=False)["v"]
    cell = grouped.median() if spec.aggregate.statistic is Statistic.MEDIAN else grouped.mean()

    def ordered(name: str, present) -> list:
        return sorted(dict.fromkeys(present), key=lambda v: _level_rank(table, name, v))

    column_levels = ordered(columns, work["c"].tolist())
    row_levels = ordered(rows, work["r"].tolist())
    matrix = cell.unstack("c").reindex(index=row_levels, columns=column_levels)
    Log.debug(
        "grid heatmap: %d x %d cell(s) (%s down, %s across) from %d row(s), %d empty",
        len(row_levels), len(column_levels), rows, columns, len(work),
        int(matrix.isna().to_numpy().sum()), layer=LAYER,
    )
    return pd.DataFrame(
        {
            Z: [matrix.to_numpy(dtype=float)],
            GRID_COLUMNS: [column_levels],
            GRID_ROWS: [row_levels],
            GRID_COLUMN_FACTOR: [columns],
            GRID_ROW_FACTOR: [rows],
        }
    )


def _matrix_frame(group: pd.DataFrame, measure: str) -> pd.DataFrame:
    """One row holding the (possibly averaged) matrix for a heatmap panel."""
    matrices = [np.asarray(v, dtype=float) for v in group[measure] if _is_sequence(v)]
    if not matrices:
        return pd.DataFrame({Z: []})
    shapes = {m.shape for m in matrices}
    if len(shapes) > 1:
        Log.warn(
            "heatmap: %d matrices with differing shapes %s — using the first",
            len(matrices),
            sorted(shapes),
            layer=LAYER,
        )
        stacked = matrices[0]
    elif len(matrices) > 1:
        Log.debug("heatmap: averaging %d matrices", len(matrices), layer=LAYER)
        stacked = np.mean(np.stack(matrices), axis=0)
    else:
        stacked = matrices[0]
    return pd.DataFrame({Z: [stacked]})


def _summarize(
    frame: pd.DataFrame,
    spec: PlotSpec,
    color: str | None,
    carry: list[str] | None = None,
    series: bool = False,
) -> pd.DataFrame:
    """Collapse the sample rows at each mark into centre + error.

    A mark is an x position and — for a band — a series: the rows that share
    both are the sample (the outermost collapsed key's levels, after the
    inner collapses; or every pooled row). ``carry`` names columns to keep
    alongside the result — the nested axis's layer columns. They are
    functionally determined by ``__x`` (the composed leaf key IS their
    combination), so grouping by them splits nothing that was not already
    split; it only keeps them from being dropped by the ``reset_index`` below,
    which is what the renderers and ``_x_axis_levels`` read the group labels
    from.

    ``__color`` is carried the same way, and for the same reason: the
    coloured layer is one of the tick layers (colour is paint —
    ``roles.GroupingLayers``), so its level is a function of ``__x`` and
    grouping by it splits nothing. It is NOT a partition key of its own;
    toggling the colour tag must leave every centre and spread untouched
    (``test_colour_is_paint.py``).

    With no sample (nothing collapsed) every group holds one row: the centre
    is the value and the spread is zero — a bar with no error bar.
    """
    group_cols = [X, *(carry or [])]
    if color and COLOR in frame.columns:
        group_cols.append(COLOR)
    if series and SERIES in frame.columns:
        group_cols.append(SERIES)
        if DASH in frame.columns:
            # A function of the series id — grouping by it splits nothing;
            # it only survives the reset_index for the renderers.
            group_cols.append(DASH)
    grouped = frame.groupby(group_cols, dropna=False, sort=False)[Y]

    statistic = spec.aggregate.statistic
    centre = grouped.median() if statistic is Statistic.MEDIAN else grouped.mean()

    # ONE definition of the error band, shared with the y limits
    # (`ylimits.spread_bounds`): two definitions would put the limits and the
    # drawing at odds, and the symptom is a band clipped by its own axis.
    low, high = spread_bounds(grouped, centre, spec)

    out = pd.concat(
        {Y: centre, Y_LOW: low, Y_HIGH: high}, axis=1
    ).reset_index()
    return out


def _summarize_exploded(
    frame: pd.DataFrame,
    spec: PlotSpec,
    color: str | None,
    index_column: str,
    series_layers: list[str] = (),
) -> pd.DataFrame:
    """A BAND/BAR panel frame from an exploded, pre-collapsed 1-D frame — the
    summary tail of ``_panel_frame`` at full resolution. The pandas reference
    for ``Reducer.summarize_series``."""
    if color is not None and color not in frame.columns:
        color = None
    out = pd.DataFrame(index=frame.index)
    out[X] = coerce_numeric(frame[index_column])
    out[Y] = coerce_numeric(frame[spec.y_measure])
    if color:
        out[COLOR] = frame[color].values
    if any(name in frame.columns for name in series_layers):
        out[SERIES] = _series_key(frame, series_layers)
        uncoloured = [name for name in series_layers if name != color and name in frame.columns]
        if uncoloured:
            out[DASH] = _series_key(frame, uncoloured)
    out = out.dropna(subset=[Y])
    out = _summarize(out, spec, color, series=SERIES in out.columns)
    if spec.kind is PlotKind.BAND:
        out = out.sort_values(X, kind="stable")
    return out.reset_index(drop=True)


def _downsample(
    frame: pd.DataFrame, max_points: int, index_column: str | None
) -> pd.DataFrame:
    """
    Reduce row count for transport.

    Striding (rather than random sampling) preserves the visual shape of 1-D
    traces, which is the case that actually gets big. The caller records the
    original size on the ResolvedPlot so the GUI can say so.
    """
    stride = max(1, len(frame) // max_points)
    reduced = frame.iloc[::stride]
    Log.warn(
        "downsampled %d row(s) to %d for transport (stride=%d)",
        len(frame),
        len(reduced),
        stride,
        layer=LAYER,
    )
    return reduced


# ---------------------------------------------------------------------------
# Ordering, encoding, labels
# ---------------------------------------------------------------------------


def _ordered_groups(
    frame: pd.DataFrame, columns: list[str], table: LongTable
) -> list[tuple[tuple, pd.DataFrame]]:
    """
    Group by ``columns`` in the factors' declared level order.

    Declared order matters: zero-padded schema keys ("01", "02", … "10") sort
    lexicographically into 1, 10, 2 under pandas' default, which is a visible
    bug on an axis and in a facet strip. ``LongTable`` carries the real order.
    """
    present = [c for c in columns if c in frame.columns]
    if not present:
        return [((), frame)]

    groups = {key: group for key, group in frame.groupby(present, dropna=False, sort=False)}
    ordered_keys = sorted(
        groups.keys(),
        key=lambda key: tuple(
            _level_rank(table, column, value)
            for column, value in zip(present, _as_tuple(key), strict=True)
        ),
    )
    return [(_as_tuple(key), groups[key]) for key in ordered_keys]


def _as_tuple(key: Any) -> tuple:
    return key if isinstance(key, tuple) else (key,)


def _level_rank(table: LongTable, column: str, value: Any) -> tuple:
    """Position of ``value`` in the factor's declared levels, else natural sort."""
    try:
        levels = table.factor(column).levels
    except KeyError:
        return (1,) + natural_sort_key(value)
    for position, level in enumerate(levels):
        if level == value or str(level) == str(value):
            return (0, position)
    return (1,) + natural_sort_key(value)


def axis_combinations(frame: pd.DataFrame, layers: list[str]) -> list[tuple[str, ...]]:
    """The distinct combinations of ``layers`` in ``frame``, as text, in
    order of appearance — ``[]`` when a layer is absent or the frame empty.

    THE rule for which leaves a nested x axis can hold, read by the preview
    (over a figure's panels, and over the plot's filtered frame for the
    missing ones) and by ``codegen`` (over the same filtered frame). Observed
    combinations, never the Cartesian product: real designs are ragged — a
    sham group with no post session — and a position for a combination
    nobody ran anywhere in the plot is not "missing data", it is no data.
    """
    if not layers or frame.empty or any(name not in frame.columns for name in layers):
        return []
    return list(
        frame[layers].astype(str).drop_duplicates().itertuples(index=False, name=None)
    )


def axis_values(frame: pd.DataFrame, column: str) -> list[Any]:
    """The distinct non-null values of a flat x factor in ``frame``, as the
    frame holds them (a numeric level stays a number). The flat-axis twin of
    :func:`axis_combinations`, with the same two readers."""
    if column not in frame.columns or frame.empty:
        return []
    return frame[column].dropna().unique().tolist()


def nested_layer_orders(table: LongTable, x_layers: list[str]) -> list[list[str]]:
    """Each nested layer's declared level order, as text (``plan_x_axis``)."""
    return [[str(level) for level in _factor_levels(table, name)] for name in x_layers]


@dataclass(frozen=True)
class _XAxis:
    """What :func:`_x_axis_levels` decided for one figure."""

    #: The flat axis' levels in order (natives), or None for a nested axis.
    order: list[Any] | None
    #: The composed nested axis, or None for a flat one.
    plan: XPlan | None
    #: Leaves of the plot this figure has no data for, as text, outermost
    #: layer first — listed whether or not they are drawn.
    missing: list[tuple[str, ...]]


def _x_axis_levels(
    panels: list[Panel],
    table: LongTable,
    x_layers: list[str],
    axis_frame: pd.DataFrame | None,
    show_missing: bool,
) -> _XAxis:
    """The figure's x levels: its own, plus — under
    ``PlotSpec.show_missing_levels`` — the plot's levels it has no data for.

    ``axis_frame`` is the plot's post-filter frame (``_Plan.frame``, every
    figure of the fan-out), so "missing" is relative to what the plot holds
    after the user's filters: a filtered-out level never returns as an empty
    tick. Taken across ALL panels so a faceted figure shares one axis; a
    panel missing a combination gets a gap in the same place as its
    neighbours rather than a differently-shaped axis.
    """
    plot_frame = axis_frame if axis_frame is not None else pd.DataFrame()
    if len(x_layers) > 1:
        own: list[tuple[str, ...]] = []
        for panel in panels:
            own.extend(axis_combinations(panel.frame, x_layers))
        held = set(own)
        missing = list(
            dict.fromkeys(
                combo
                for combo in axis_combinations(plot_frame, x_layers)
                if combo not in held
            )
        )
        combinations = own + missing if show_missing else own
        return _XAxis(
            order=None,
            plan=plan_x_axis(combinations, nested_layer_orders(table, x_layers)),
            missing=sorted(missing, key=lambda combo: _combo_rank(table, x_layers, combo)),
        )

    x_factor = x_layers[0]
    present = _level_order(table, x_factor, [p.frame for p in panels], X) or []
    held_text = {str(value) for value in present}
    missing_values = [
        value for value in axis_values(plot_frame, x_factor) if str(value) not in held_text
    ]
    order = present + missing_values if show_missing else present
    order = sorted(order, key=lambda v: _level_rank(table, x_factor, v))
    missing_values = sorted(missing_values, key=lambda v: _level_rank(table, x_factor, v))
    return _XAxis(order=order, plan=None, missing=[(str(v),) for v in missing_values])


#: Joins a missing nested leaf's layer values (outermost first) into the one
#: string ``ResolvedPlot.missing_x`` lists it as.
MISSING_X_JOIN = " / "


def _describe_missing(missing: list[tuple[str, ...]], limit: int = 8) -> str:
    names = [MISSING_X_JOIN.join(values) for values in missing]
    more = f" … +{len(names) - limit} more" if len(names) > limit else ""
    return ", ".join(names[:limit]) + more


def _combo_rank(table: LongTable, layers: list[str], combo: tuple[str, ...]) -> tuple:
    return tuple(
        _level_rank(table, name, value) for name, value in zip(layers, combo, strict=True)
    )


def _factor_levels(table: LongTable, name: str) -> list[Any]:
    try:
        return table.factor(name).levels
    except KeyError:
        return []


def _unlabelled_x_order(panels: list[Panel]) -> list[Any] | None:
    """``[UNLABELLED_X]`` when the marks sit at the one unlabelled categorical
    position (no tick layer — nothing groups; since colour became paint the
    coloured layer is a tick too); ``None`` for a numeric x (a 1-D index, an
    x measure, a 2-D matrix). Read off the panel frames' ``__x`` so the
    answer is the one the frames were actually built with. Without this the axis had no level
    order at all and read as NUMERIC: plotly still drew the bars (it builds
    its own category axis from the ``""`` strings) but every "Show sample"
    overlay was silently dropped, and the matplotlib export placed the bars
    at NaN (scistack.log 2026-09-21: colour by ColName with ColName the only
    grouping layer).
    """
    for panel in panels:
        if X not in panel.frame.columns or panel.frame.empty:
            continue
        column = panel.frame[X]
        return [UNLABELLED_X] if bool((column.astype(str) == UNLABELLED_X).all()) else None
    return None


def _level_order(
    table: LongTable, column: str | None, frames: list[pd.DataFrame], frame_column: str
) -> list[Any] | None:
    """The levels of ``column`` present across ``frames`` (the panels' mark
    frames, or their sample frames), in the declared level order."""
    if not column:
        return None
    present: list[Any] = []
    for frame in frames:
        if frame_column in frame.columns:
            present.extend(frame[frame_column].dropna().unique().tolist())
    unique = list(dict.fromkeys(present))
    return sorted(unique, key=lambda v: _level_rank(table, column, v))


@dataclass(frozen=True)
class GridPlan:
    """Where each labelled panel sits, and how big the grid ended up."""

    #: (row, col) per input label, in the same order.
    cells: list[tuple[int, int]]
    n_rows: int
    n_cols: int
    row_labels: list[str]
    col_labels: list[str]
    notes: list[str]

    @property
    def fills_row_major(self) -> bool:
        """
        True when the occupied cells are a gapless left-to-right, top-to-bottom
        prefix of the grid — the panels may be in any ORDER, but there are no
        holes. That is exactly the case seaborn's ``col_wrap`` + ``col_order``
        can reproduce, so ``codegen`` asks before claiming the exported figure
        matches the preview.
        """
        return sorted(self.cells) == [
            divmod(index, self.n_cols) for index in range(len(self.cells))
        ]

    def labels_in_grid_order(self, labels: list[str]) -> list[str]:
        """``labels`` re-ordered the way the grid reads: row by row."""
        return [label for _, label in sorted(zip(self.cells, labels, strict=True))]


def plan_layout(labels: list[str], facet) -> GridPlan:
    """
    Decide the facet grid from panel labels alone — no data involved.

    Separate from :func:`_assign_grid` so the same placement can be replayed by
    ``codegen`` (to emit a matching ``col_order``) and asserted in tests without
    building frames. The rules below are the whole layout contract.

    The grid is ``n_rows x n_cols`` (see ``spec.grid_shape_for``: naming one
    dimension computes the other). Each row and column slot may carry a matcher
    that claims the panels whose label it matches — which is what makes a layout
    describable ("left column = names starting with L") and therefore reusable
    across variables, rather than a hand-arrangement of one figure. Blank slots
    take whatever is left over, in resolution order.

    Two invariants, both of them things the user has been bitten by:

    * **No cell is ever claimed twice.** Every placement goes through
      ``occupied``; a panel whose ruled cell is taken spills to the next free
      cell (growing the grid if it must) and says so in the returned notes.
      Two panels in one cell means two plotly axis pairs with an identical
      domain, i.e. traces drawn on top of each other.
    * **Nothing is dropped.** A panel matching nothing is free to take any
      remaining cell, and the grid grows a trailing "other" row/column if there
      is none. Silently losing a muscle because a pattern had a typo is the
      worst possible failure here.

    """
    if not labels:
        return GridPlan(cells=[], n_rows=1, n_cols=1, row_labels=[], col_labels=[], notes=[])
    # One panel is always a 1 x 1 grid: nothing separates panels, or the
    # factors that do have one level between them. A pinned N rows/cols or
    # written slots would otherwise lay the one plot out in a grid of empty
    # cells (user, 2026-09-26). The pins stay in the spec, so a second panel
    # brings the layout back.
    if len(labels) == 1:
        if facet.n_rows or facet.n_cols or facet.rows or facet.cols:
            Log.debug(
                "facet grid 1x1 for a single panel %r: ignoring n_rows=%s n_cols=%s, "
                "%d row slot(s), %d column slot(s)",
                labels[0],
                facet.n_rows,
                facet.n_cols,
                len(facet.rows),
                len(facet.cols),
                layer=LAYER,
            )
        return GridPlan(
            cells=[(0, 0)], n_rows=1, n_cols=1, row_labels=[], col_labels=[], notes=[]
        )

    # Slot POSITION is meaningful, so the blanks stay in the list: rules[1] is
    # row 2 whether or not row 1 was filled in. Blank matchers never match (see
    # Matcher.is_blank), so an unset slot claims nothing and simply receives
    # whatever is still unplaced.
    row_slots, col_slots = list(facet.rows), list(facet.cols)
    notes: list[str] = []

    n_rows, n_cols = grid_shape_for(len(labels), facet.n_rows, facet.n_cols)
    # A pinned dimension wins over leftover slots: shrinking a 4-row grid to 2
    # must not be undone by the two rules the user had already written into
    # rows 3 and 4. They stay in the spec (re-widening brings them back) but
    # they are not rows. An unpinned dimension does the opposite — it widens to
    # hold every slot that was written.
    if facet.n_rows:
        row_slots = row_slots[:n_rows]
    else:
        n_rows = max(n_rows, len(row_slots))
    if facet.n_cols:
        col_slots = col_slots[:n_cols]
    else:
        n_cols = max(n_cols, len(col_slots))

    has_row_rules = any(not m.is_blank for m in row_slots)
    has_col_rules = any(not m.is_blank for m in col_slots)
    row_slot = [_match_index(row_slots, label) for label in labels]
    col_slot = [_match_index(col_slots, label) for label in labels]

    occupied: dict[tuple[int, int], str] = {}
    cells: list[tuple[int, int] | None] = [None] * len(labels)
    spilled: list[int] = []

    def claim(index: int, row: int, col: int) -> bool:
        if (row, col) in occupied:
            return False
        occupied[(row, col)] = labels[index]
        cells[index] = (row, col)
        return True

    # Pass A: both axes ruled — the panel has an exact address.
    for index, (row, col) in enumerate(zip(row_slot, col_slot, strict=True)):
        if row is None or col is None:
            continue
        if not claim(index, row, col):
            spilled.append(index)
            notes.append(
                f"{labels[index]!r} and {occupied[(row, col)]!r} both match row "
                f"{row + 1} and column {col + 1}; {labels[index]!r} was moved to "
                f"the next free cell."
            )

    # Pass B: one axis ruled — first FREE cell along the other, so panels stack
    # down a ruled column / flow across a ruled row without ever colliding.
    for index, (row, col) in enumerate(zip(row_slot, col_slot, strict=True)):
        if (row is None) == (col is None):
            continue
        if row is None:
            free = next((r for r in range(n_rows) if (r, col) not in occupied), None)
            placed = free is not None and claim(index, free, col)
        else:
            free = next((c for c in range(n_cols) if (row, c) not in occupied), None)
            placed = free is not None and claim(index, row, free)
        if not placed:
            spilled.append(index)
            axis = "column" if row is None else "row"
            notes.append(
                f"{labels[index]!r} matches a {axis} rule but that {axis} is "
                f"full; it was moved to the next free cell."
            )

    # Pass C: unconstrained panels fill what is left, in resolution order. With
    # no rules at all this is the plain wrapped flow.
    free_cells = (
        (r, c) for r in range(n_rows) for c in range(n_cols) if (r, c) not in occupied
    )
    for index, (row, col) in enumerate(zip(row_slot, col_slot, strict=True)):
        if row is not None or col is not None:
            continue
        cell = next(free_cells, None)
        if cell is None:
            spilled.append(index)
        else:
            claim(index, *cell)

    # Pass D: everything that could not take its own cell. The grid grows rather
    # than letting two panels share one.
    for index in spilled:
        row, col = _first_free_cell(occupied, n_rows, n_cols)
        if row >= n_rows:
            n_rows = row + 1
            notes.append(
                f"The grid grew to {n_rows} rows so that {labels[index]!r} could "
                f"have a cell of its own."
            )
        claim(index, row, col)

    # Shrink a dimension the user did NOT pin down to what the panels actually
    # used: "2 rows of muscles" should not leave a trailing empty column just
    # because the starting estimate was wider. A pinned dimension is honoured
    # as given — the user asked for that much room.
    placed = [cell for cell in cells if cell is not None]
    if facet.n_rows is None and placed:
        n_rows = max(len(row_slots), max(row for row, _ in placed) + 1)
    if facet.n_cols is None and placed:
        n_cols = max(len(col_slots), max(col for _, col in placed) + 1)

    # Anything past the declared slots holds panels no rule claimed. Label it,
    # so a typo in a pattern shows up as an "other" column rather than as a
    # muscle mysteriously sitting on the end.
    row_labels = _rule_labels(row_slots)
    col_labels = _rule_labels(col_slots)
    if has_row_rules and n_rows > len(row_slots):
        row_labels += ["other"] * (n_rows - len(row_slots))
        notes.append("Some panels matched no row rule — see the 'other' row(s).")
    if has_col_rules and n_cols > len(col_slots):
        col_labels += ["other"] * (n_cols - len(col_slots))
        notes.append("Some panels matched no column rule — see the 'other' column(s).")

    return GridPlan(
        # Every pass above ends by claiming a cell, so None is unreachable —
        # but a panel with no cell would be a panel the renderer never draws.
        cells=[(0, 0) if cell is None else cell for cell in cells],
        n_rows=n_rows,
        n_cols=n_cols,
        row_labels=row_labels,
        col_labels=col_labels,
        notes=notes,
    )


def _assign_grid(panels, facet) -> tuple[int, int, list[str], list[str], list[str]]:
    """
    Place every panel in the grid, and report its shape.

    Thin wrapper over :func:`plan_layout` — the placement decision is made from
    panel labels alone so that ``codegen`` can replay it, and applied to the
    Panel objects here.

    Returns ``(n_rows, n_cols, row_labels, col_labels, notes)``.
    """
    plan = plan_layout([panel.title for panel in panels], facet)
    for panel, (row, col) in zip(panels, plan.cells, strict=True):
        panel.grid_row, panel.grid_col = row, col

    for note in plan.notes:
        Log.warn("facet layout: %s", note, layer=LAYER)
    Log.debug(
        "facet grid %dx%d from %d row rule(s), %d column rule(s): %s",
        plan.n_rows,
        plan.n_cols,
        len(facet.row_rules),
        len(facet.col_rules),  # non-blank only: the rules the user actually wrote
        ", ".join(f"{p.title or '?'}@({p.grid_row},{p.grid_col})" for p in panels),
        layer=LAYER,
    )
    return plan.n_rows, plan.n_cols, plan.row_labels, plan.col_labels, plan.notes


def _first_free_cell(
    occupied: dict[tuple[int, int], str], n_rows: int, n_cols: int
) -> tuple[int, int]:
    """
    First unoccupied cell in row-major order, growing past the last row when the
    grid is full — the caller widens the grid rather than overlap two panels.
    """
    for row in range(n_rows):
        for col in range(n_cols):
            if (row, col) not in occupied:
                return row, col
    return n_rows, 0


def _match_index(rules: list[Matcher], label: str) -> int | None:
    """First rule that matches, or None. First match wins — order is the tie-break."""
    for index, rule in enumerate(rules):
        if rule.matches(label):
            return index
    return None


def _rule_labels(rules: list[Matcher]) -> list[str]:
    return [rule.display for rule in rules]


def _encoding_for(
    kind: PlotKind,
    color: str | None,
    shape: Shape,
    has_series: bool = False,
    has_dash: bool = False,
) -> Encoding:
    if shape is Shape.MATRIX_2D or kind is PlotKind.HEATMAP:
        # A 2-D measure's matrix, or a grid heatmap's (`_grid_frame`).
        return Encoding(x=None, y=None, z=Z)
    # A band carries a series column whenever an uncoloured grouping layer
    # splits it (one band per leaf group); a line or spaghetti always does.
    series = kind in (PlotKind.LINE, PlotKind.SPAGHETTI) or (
        kind is PlotKind.BAND and has_series
    )
    return Encoding(
        x=X,
        y=Y,
        color=COLOR if color else None,
        y_low=Y_LOW if kind in SUMMARY_KINDS else None,
        y_high=Y_HIGH if kind in SUMMARY_KINDS else None,
        series=SERIES if series else None,
        dash=DASH if has_dash else None,
    )


@takes_compiled
def x_axis_title(
    spec: PlotSpec,
    table: LongTable,
    x_layers: list[str],
    index_column: str | None,
    text: DisplayText | None = None,
) -> str:
    """The x axis title — the ONE owner, read by both renderers (through
    ``Labels.x``) and by ``codegen``.

    A **nested** categorical axis gets none. Its tick labels and bracket
    rows already name every level, so "session / InterventionGroup" only
    repeated what sits directly above and below it, and in a saved figure it
    collided with the bracket row (user, 2026-09-23; spec/images/graph1.png).
    A single-layer axis keeps its factor's name: its tick labels (``BL``,
    ``MID24``) do not say what they are. ``StyleOptions.x_label`` always wins;
    otherwise a name alias (``aliases``) does. ``text`` is the figure's merged
    aliases; without one (``codegen``) they are merged here.
    """
    if spec.style.x_label:
        return spec.style.x_label
    if spec.x_measure is None and len(x_layers) > 1:
        return ""
    if text is None:
        text = display_text(spec, table)
    if spec.kind in UNIVARIATE_KINDS:
        # The measure itself is binned (or smoothed) along x; y counts it.
        return text.name(spec.y_measure, table.measure(spec.y_measure).display)
    if spec.x_measure:
        return text.name(spec.x_measure, table.measure(spec.x_measure).display)
    if x_layers:
        return text.name(x_layers[0], table.factor(x_layers[0]).display)
    return index_column or ""


def _aliasable_measures(spec) -> list[str]:
    """What the Labels section names as measures: each plotted variable (an
    alias is written under the variable, never the stack's ``y`` / ``x``;
    ``text.aliases._name_stacked_columns`` composes the axis title)."""
    from ..model.compiled import stacked_variables

    return [*stacked_variables(spec, "y"), *(
        v for v in stacked_variables(spec, "x") if v not in stacked_variables(spec, "y")
    )] or [spec.y_measure]


def field_title(table: LongTable, figure_key: dict[str, Any], text: DisplayText) -> str | None:
    """The y title of a figure that shows ONE field of a struct / table
    variable, or None when no field makes the figures.

    A variable with fields (``SegmentedEMG``: RHAM, RRF, ...) drawn one figure
    per field has a y axis that measures that field, so the field names it;
    the variable's own name would say the same thing on every figure. The same
    holds for a key read from the field names (a derived ``Muscle``). The text
    is the level's DISPLAY text (``DisplayText.level``): an alias set in the
    Labels section, or the project's, is what is drawn, never the raw name
    when one is set. A typed y label (``style.y_label``) still wins, in the
    caller. Several such keys are joined the way a panel's title is.

    A field per PANEL needs nothing here: its panel title already is the
    field (``render.base.panel_y_title``, the same display text)."""
    fields = {f.name for f in table.factors if f.is_field}
    named = [
        name
        for name in figure_key
        if table.has_factor(name) and (name in fields or table.factor(name).derived_from in fields)
    ]
    if not named:
        return None
    title = " · ".join(text.level(name, figure_key[name]) for name in named)
    Log.debug("y title from the field(s) %s of the figure: %r", named, title, layer=LAYER)
    return title


def _labels_for(
    spec: PlotSpec,
    table: LongTable,
    x_layers: list[str],
    color: str | None,
    index_column: str | None,
    figure_key: dict[str, Any],
    dash_layers: list[str] = (),
    sample_color: str | None = None,
    text: DisplayText | None = None,
    comparison: "ComparisonPlan | None" = None,
) -> Labels:
    """Every title the figure draws, with name and level aliases applied
    (``text``: the figure's :class:`aliases.DisplayText`)."""
    style = spec.style
    text = text if text is not None else display_text(spec, table)
    x_label = x_axis_title(spec, table, x_layers, index_column, text)

    # A typed title wins; otherwise the measure's name, said as what was
    # computed when compared (`compare.y_title`, the export's title too).
    # A figure of ONE field of a struct / table variable (or of one level of
    # a key read from the field names) is named by that field: `field_title`.
    measure_name = field_title(table, figure_key, text) or text.name(
        spec.y_measure, table.measure(spec.y_measure).display
    )
    y_label = style.y_label or comparison_title(comparison, measure_name, text, table)
    if spec.kind is PlotKind.HISTOGRAM and not style.y_label:
        # What a bar's height IS (bins.y_title); the measure names x.
        from .bins import y_title as histogram_y_title

        y_label = histogram_y_title(spec.histogram.stat)
    if spec.kind is PlotKind.KDE and not style.y_label:
        from .kde import Y_TITLE as KDE_Y_TITLE

        y_label = KDE_Y_TITLE

    title = style.title
    if title is None and figure_key:
        title = text.figure_title(figure_key, table)

    def named(factor: str) -> str:
        return text.name(factor, table.factor(factor).display)

    z_label = ""
    if spec.kind is PlotKind.HEATMAP and table.shape_of(spec.y_measure) is not Shape.MATRIX_2D:
        # A grid heatmap: its axes are its two grouping layers, and the
        # measure is the colour scale.
        columns, rows = grid_layers(spec, table)
        if columns is not None and rows is not None:
            z_label = y_label
            x_label = style.x_label or named(columns)
            y_label = named(rows)

    return Labels(
        x=x_label,
        y=y_label,
        color=named(color) if color else None,
        # Outermost first, as the dash ids themselves are composed.
        dash=(" / ".join(named(name) for name in reversed(list(dash_layers))) or None),
        sample=named(sample_color) if sample_color else None,
        title=title,
        z=z_label,
    )


def _log_panel_overrides(
    spec: PlotSpec, panels: list[Panel], figure_key: dict[str, Any]
) -> None:
    """One INFO per figure: which per-panel overrides applied, with the limits
    each panel ended up with, and how many matched no panel here (kept in the
    spec, inert — they may still match in another ITERATE figure)."""
    applied = []
    for panel in panels:
        override = override_for(spec, panel.key)
        if override is None:
            continue
        limits = (
            f"y {panel.y_limits[0]:.6g} to {panel.y_limits[1]:.6g}"
            if panel.y_limits
            else "y autoscaled"
        )
        applied.append(f"{override.describe()} {limits}")
    inert = unmatched(spec, [panel.key for panel in panels])
    Log.info(
        "panel overrides%s: %d applied (%s), %d not in this figure%s",
        f" [{_figure_label(figure_key)}]" if figure_key else "",
        len(applied),
        "; ".join(applied) or "none",
        len(inert),
        f" ({'; '.join(o.describe() for o in inert)})" if inert else "",
        layer=LAYER,
    )


def _figure_limits(panels: list[Panel]) -> tuple[float, float] | None:
    """The figure's y limits, or None when its panels do not share one range.

    Read off the panels rather than recomputed, so the figure-level number and
    the panel-level ones cannot disagree. ``None`` is meaningful: it is how a
    renderer learns it must give each panel its own axis instead of sharing one
    (``render.base.shares_y_axis``).
    """
    if not panels:
        return None
    first = panels[0].y_limits
    if first is None:
        return None
    return first if all(panel.y_limits == first for panel in panels) else None


def unique_values(frame: pd.DataFrame, column: str) -> list[Any]:
    """Distinct values of a column, natural-sorted. Used by sources for levels."""
    if column not in frame.columns:
        return []
    return sorted(frame[column].dropna().unique().tolist(), key=natural_sort_key)


def iter_columns(names: Iterable[str]) -> list[str]:
    return [n for n in names if n]
