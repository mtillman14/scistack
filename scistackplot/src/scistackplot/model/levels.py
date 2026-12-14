"""A layer's own level: the data ONE call of its plotting function receives.

Plan ``.claude/plan-plot-studio-three-section-rail.md``, decision D1 (user,
2026-12-10), Plot Studio's "Call once per <schema key>":

* at the lowest key one call gets one record: a time series is one line;
* at a higher key one call gets every record below it. A function that draws
  its records (Line, Scatter) draws them all; one that SUMMARISES
  (:func:`summarises`: Mean ± spread, the ``band``) draws one mean and its
  spread per call, so the level says what is averaged.

``Layer.level`` is None for "the function's default": a drawing function
draws every record whatever its level, and a summarising one with no level
averages the deepest key only (what ``Layer.summary`` always did).

This module owns what a level MEANS for the keys inside a figure
(:func:`inside_roles`, read by ``roles.figure_level_roles``, the owner of
"one figure per …"), when a layer is coarser than the figure
(:func:`coarser_than_figure`) and what the rail offers
(:func:`level_report`, ``capabilities.layers[]``). Layers at different
levels are reduced apart (``compiled.REDUCTION_FIELDS`` names ``level``).

**Levels first (plan ``.claude/plan-plot-studio-levels-first-rail.md``, user
decisions L1-L3, 2026-12-12).** The level is now the ONE owner of "is this
layer averaged":

* a layer with no level of its own takes the plot's ``mark_level``
  (:func:`inherit`), so the figure sets one default and a layer overrides it;
* a 1-D or x-y layer whose level leaves keys below it inside the figure is
  averaged over them, and one whose level is the deepest key draws its
  records (:func:`settle`). Line and "Mean ± spread" are one plot type: the
  rail offers Line, and the compiled kind is the band exactly when the layer
  averages. ``Layer.summary`` is no longer something the rail writes; a
  stored ``summary`` with NO level keeps its old meaning (the deepest key
  averaged), so plots saved before this still draw the same;
* a layer whose marks sit on schema keys (bar, box, point …) puts every key
  from below the figure level down to its level on x, nested, and averages
  the keys below (``roles.figure_level_roles``, reading :func:`tick_keys`).

A layer COARSER than the figure (one call per session, one figure per trial)
is allowed (decision D6): its reduction group fans out at its own level and
``reduce.compose`` draws it in every figure it covers. The FIRST shown layer
cannot be: its fan-out is the plot's figures, so it is drawn from each
figure's own records and the report says so.
"""

from __future__ import annotations

import math
from dataclasses import replace
from typing import TYPE_CHECKING, Callable

from scistacklog import Log

from . import partition
from .partition import averaged_keys, level_depth  # noqa: F401 (the owner; read here by name)
from .spec import WHOLE_DATASET, PlotKind, Role

if TYPE_CHECKING:  # pragma: no cover
    from .spec import Layer

LAYER = "scistackplot"

#: The built-in kinds that draw ONE summary per call (centre ± spread over
#: the call's records) instead of the records themselves. Choosing one sets
#: ``Layer.summary``; choosing any other clears it (the rail's Function
#: select, through ``capabilities.layers[].kinds[].summary``).
SUMMARISING_KINDS: tuple[PlotKind, ...] = (PlotKind.BAND,)


def summarises(kind: PlotKind) -> bool:
    """Whether a layer of ``kind`` draws one summary per call (module
    docstring). The one owner of "is this function a summary"."""
    return kind in SUMMARISING_KINDS


def figure_cut(spec, depths: dict, *, quiet: bool = False) -> float:
    """The depth at or above which keys are separate figures for ``spec``'s
    reduction group: the plot level's, or the layer level's when this group
    is an overlay COARSER than the figure (module docstring). ``quiet``
    skips the log line (a caller asking only to decide something else)."""
    figure = spec.figure_level
    if figure == WHOLE_DATASET:
        cut: float = 0
    elif figure in depths:
        cut = depths[figure]
    else:
        # The level is not in this table (a subject-level variable asked for
        # one figure per trial): every key this table has is at or above it.
        cut = math.inf
    own = level_depth(getattr(spec, "level", None), depths)
    if own is not None and own < cut and getattr(spec, "overlay", False):
        if quiet:
            return own
        Log.info(
            "[level] %s (per %s) is coarser than the figure (per %s): drawn in every figure it covers",
            getattr(spec, "drawn_layer_names", None) or "layer",
            spec.level,
            figure,
            layer=LAYER,
        )
        return own
    return cut


def ordered_keys(keys: list[str], order: "list[str] | None") -> list[str]:
    """``keys`` (outermost first) in a plot's own ``order``: the keys the
    order names come first, as it lists them, and the rest follow as they
    were. A name that is no key is ignored. The one rule of
    ``PlotSpec.key_order`` (L4), the same completion a stored key order gets
    (``scidb.store.key_orders.complete``)."""
    named = [key for key in dict.fromkeys(order or []) if key in keys]
    return [*named, *(key for key in keys if key not in named)]


def inherit(spec):
    """``spec`` with every layer's level made explicit: its own, else the
    plot's ``mark_level`` ("One mark per", the figure's default; L1). The
    same object when nothing changes, and idempotent. Axis lines and
    ``plot_`` functions are left alone: neither draws marks per key.

    THE one reader of ``PlotSpec.mark_level``: ``compiled.compile_spec`` and
    ``compiled.reduction_groups`` call it first, so everything below them
    reads ``Layer.level`` alone."""
    mark = getattr(spec, "mark_level", None)
    if mark is None or spec.figure_level is None:
        return spec
    layers = [
        replace(layer, level=mark)
        if layer.level is None and layer.kind not in (PlotKind.AXIS_LINE, PlotKind.CUSTOM)
        else layer
        for layer in spec.layers
    ]
    if all(a is b for a, b in zip(layers, spec.layers)):
        return spec
    return replace(spec, layers=layers)


#: The kinds whose marks run along a NUMBER line (a 1-D variable's samples,
#: or an x variable): for these the level decides lines vs a mean ± spread.
_NUMERIC_KINDS = (PlotKind.LINE, PlotKind.BAND, PlotKind.SCATTER, PlotKind.CONNECTED, PlotKind.REGRESSION)


def settle(spec, table):
    """``spec`` (a ``CompiledSpec``) with ``summary`` and the line/band kind
    DERIVED from its level and ``table``'s keys (module docstring, "Levels
    first"): averaged when the level leaves a key below it inside the
    figure, drawn record by record otherwise. The same object when nothing
    changes. Called at the one spec/table boundary (``boundary.takes_compiled``).

    Untouched: a plot with no plot level, a layer with no level (the old
    ``summary`` switch keeps its meaning) and every kind that is not numeric
    (their level is read by ``roles.figure_level_roles``)."""
    spec = _with_group_level(spec, table)
    if spec.figure_level is None or spec.is_empty or spec.level is None:
        return spec
    if spec.kind not in _NUMERIC_KINDS:
        return spec
    from .roles import hierarchy_keys

    keys = hierarchy_keys(table)
    depths = table.factor_depths
    cut = figure_cut(spec, depths, quiet=True)
    # What the level MEANS is the partition's (model.partition, the one owner).
    _, averaged = partition.describe(spec.drawn_layer_names, spec.level, keys, depths, cut)
    summary = bool(averaged)
    swap = {PlotKind.LINE: PlotKind.BAND} if summary else {PlotKind.BAND: PlotKind.LINE}
    kind = swap.get(spec.kind, spec.kind)
    styles = {
        name: replace(style, kind=swap[style.kind]) if style.kind in swap else style
        for name, style in spec.layer_styles.items()
    }
    if summary == spec.summary and kind is spec.kind and all(styles[n] is spec.layer_styles[n] for n in styles):
        return spec
    Log.debug(
        "[level] %s: one mark per %s, averages %s -> %s",
        spec.drawn_layer_names,
        spec.level,
        averaged or "nothing",
        kind,
        layer=LAYER,
    )
    return replace(spec, summary=summary, kind=kind, layer_styles=styles)


def _with_group_level(spec, table):
    """``spec`` with a stored Group by (``Layer.group_by``) turned into the
    level everything below reads: its innermost key on ``table``, which
    ``reduce.layers`` nested for it (``partition.nesting_for``). The lead's
    Group by likewise, on an overlay. The same object when the layers name
    no Group by. THE one reader of ``CompiledSpec.group_by``."""
    own, lead = getattr(spec, "group_by", None), getattr(spec, "lead_group_by", None)
    if spec.figure_level is None:
        return spec
    if own is None and lead is None:
        # Nothing stored on the layer: a column factor the plot draws a
        # panel each for is still split (a panel key always splits).
        panelled = split_fields(None, table, spec.roles)
        return replace(spec, split_fields=panelled) if panelled else spec
    from .roles import hierarchy_keys

    keys = hierarchy_keys(table)
    changes: dict = {}
    if own is not None:
        changes["level"] = partition.level_of(own, keys, spec.figure_level)
        # A table's columns are no hierarchy key, so no level can say "one
        # mark per column": the set names the column factor itself.
        changes["split_fields"] = split_fields(own, table, spec.roles)
        # An older Summary switch means nothing beside a set: the set says
        # what is averaged (it is re-derived below for the numeric kinds).
        changes["summary"] = False
    if lead is not None:
        changes["lead_level"] = partition.level_of(lead, keys, spec.figure_level)
    Log.debug(
        "[partition] %s: group by %s on keys %s -> level %s",
        spec.drawn_layer_names, own, keys, changes.get("level", spec.level), layer=LAYER,
    )
    return replace(spec, group_by=None, lead_group_by=None, **changes)


def keyed_fields(table) -> list[str]:
    """The COLUMN factors of ``table`` (``ColName``) that keys were read
    from (``reduce.derived_keys``): the ones a layer's Group by may name.
    A table with no column-name key has none: its columns are one panel
    each, whatever the Group by (``roles.figure_level_roles``)."""
    # A comparison key (`compared_with`) is read off two keys agreeing, not
    # off the names: comparing the columns with something keys nothing.
    keyed = {f.derived_from for f in table.factors if f.derived_from and f.compared_with is None}
    return [f.name for f in table.field_factors if f.name in keyed]


def split_fields(group_by: "list[str] | None", table, roles=None) -> tuple[str, ...]:
    """The column factors of ``table`` that split the marks: those of
    :func:`keyed_fields` a stored Group by names, or the plot draws a panel
    each for (``roles``: ``partition.panel_keys``; a panel key always
    splits). THE one statement of "the columns split the marks"; otherwise
    they are averaged within each mark, which is what a column-name key
    alone draws."""
    named = set(group_by or ()) | set(partition.panel_keys(roles))
    chosen = tuple(name for name in keyed_fields(table) if name in named)
    if chosen:
        Log.debug("[partition] group by %s: one mark per %s too", list(group_by or ()), list(chosen), layer=LAYER)
    return chosen


def tick_keys(spec, inside: list[str], depths: dict, cap: int) -> tuple[list[str], list[str]] | None:
    """For a layer whose marks sit on schema keys (bar, box, point …):
    ``(x keys, panel keys)`` its level puts inside a figure, outermost
    first, or None when it has no level (the old default applies: the
    outermost key inside the figure on x).

    Every key from below the figure level down to the layer's level is a
    nested x tick; at most ``cap`` nest (``spec.MAX_X_LAYERS``), so the
    outermost extra ones are panels. Keys below the level are averaged
    (the caller's default for every key not returned here)."""
    own = level_depth(getattr(spec, "level", None), depths)
    if own is None:
        return None
    shown = [key for key in inside if depths[key] <= own]
    return shown[-cap:] if cap else [], shown[:-cap] if cap else shown


def inside_roles(spec, inside: list[str], depths: dict, colour: str | None) -> dict[str, Role]:
    """The role of every key drawn INSIDE a numeric figure, for ``spec``'s
    reduction group (its ``summary`` and ``level``). Group by alone decides
    (user decision 2026-12-12, ``.claude/plan-derived-keys-and-group-by-
    structure.md``):

    * the keys the group AVERAGES are COLLAPSE: none for a drawing function;
      for a summarising one every key below its level, or the deepest key
      alone when it has no level;
    * every other key splits the marks WITHIN the panel, on the same axes
      (GROUP), however many there are.

    A key is a panel only when the spec says so (an explicit FACET role,
    which the caller merges over these): Group by splits between panels and
    within one, and the default is within. ``colour`` paints and decides
    nothing here.

    Before 2026-12-12 only the innermost grouped key was on the axes and
    each key above it was a panel, and the colour key was always a GROUP:
    "trial + side" and "trial, coloured by side" were the same marks laid
    out differently.
    """
    if not inside:
        return {}
    deepest = inside[-1]
    own = level_depth(getattr(spec, "level", None), depths)
    if not spec.summary:
        averaged: list[str] = []
    elif own is None:
        averaged = [deepest]
    else:
        averaged = [key for key in inside if depths[key] > own]
    return {key: Role.COLLAPSE if key in averaged else Role.GROUP for key in inside}


def nothing_to_average(spec, roles: dict) -> str | None:
    """Why a summarising layer draws nothing under ``spec``'s plot level, in
    the rail's words, or None when that is not the problem. Two ways to have
    nothing to average: the layer is called once per record (its level is the
    deepest key), or it is the first shown layer and each figure holds one
    record (one figure per trial)."""
    if spec.figure_level is None or not summarises(spec.kind):
        return None
    if spec.roles:
        # Roles set by hand win over the plot level: the levels are not why.
        return None
    if any(role is Role.COLLAPSE for role in roles.values()):
        return None
    name = (getattr(spec, "drawn_layer_names", None) or ["The first layer"])[0]
    per = "the whole dataset" if spec.figure_level == WHOLE_DATASET else spec.figure_level
    if roles.get(spec.level) is Role.GROUP:
        # Its own level is inside the figure and nothing lies below it.
        said = (
            f"{name} is a mean ± spread called once per {spec.level}: each call gets one record, "
            f"so there is nothing to average. Choose a higher \"Call once per\"."
        )
    else:
        said = (
            f"{name} is a mean ± spread, and it is the first shown layer, which sets the figures: "
            f"with one figure per {per} there is one record in each figure and nothing to average. "
            f"Choose a higher \"One figure per\", or drag a Line layer to the top of the list."
        )
    Log.warn("[level] %s", said, layer=LAYER)
    return said


def coarser_than_figure(layer: "Layer", figure_level: str | None, depths: dict, *, lead: bool) -> str | None:
    """The sentence the rail shows when ``layer`` is called at a level above
    the figure's, or None. Allowed (D6), so this explains, never refuses."""
    own = level_depth(layer.level, depths)
    if own is None or figure_level in (None, WHOLE_DATASET) or figure_level not in depths:
        return None
    if own >= depths[figure_level]:
        return None
    per = "the whole dataset" if layer.level == WHOLE_DATASET else layer.level
    if lead:
        return (
            f"{layer.name} is the first shown layer, which sets the figures: with one figure "
            f"per {figure_level} it is drawn from each figure's own records, not once per {per}. "
            f"Drag another layer to the top of the list to draw it once per {per}."
        )
    return (
        f"{layer.name} is called once per {per}, but there is one figure per {figure_level}: "
        f"every {figure_level}'s figure of one {per} shows the same {layer.name}."
    )


def _cut_for(cut: float, own: float | None, lead: bool) -> float:
    """The figure cut a layer's averaging is counted from: the figure's, or
    the layer's own level when it is drawn over another layer and COARSER
    than the figure (D6: it then covers several figures)."""
    return min(cut, own) if own is not None and not lead else cut


def _per(level: str | None) -> str:
    return "the whole dataset" if level == WHOLE_DATASET else str(level)


def level_report(
    layer: "Layer",
    keys: list[str],
    depths: dict,
    figure_level: str | None,
    *,
    lead: bool,
    mark_level: str | None = None,
    numeric: bool = True,
    needs_sample: bool = False,
    roles=None,
) -> dict:
    """What the rail's "One mark per" shows for ``layer`` (levels-first plan):

    ``level``
        The level in effect: the layer's own, else the plot's ``mark_level``
        (:func:`inherit`), else the plot type's default (``default``).
    ``own``
        The layer's own level, or None while it follows the figure's.
    ``inherits``
        The level it has with none of its own: what "Same as figure (…)"
        names.
    ``levels``
        ``[{level, available, reason, averages}]``, outermost first:
        ``averages`` are the keys one mark of that level averages and
        ``group_by`` the keys that split its marks (``model.partition``:
        the two partition the keys inside the figure). The whole
        dataset is offered when the figure is of the whole dataset, or to a
        layer drawn over another (D6). A level ABOVE the figure's is greyed
        for the first shown layer, which sets the figures; a type that needs
        several records per mark (box, violin, histogram, density) greys
        the deepest key.
    ``averages``
        The keys the level in effect averages; empty = every record drawn.
    ``coarser_than_figure``
        :func:`coarser_than_figure`'s sentence, or None.

    ``numeric`` is whether the layer's marks run along a number line (1-D,
    x-y) or sit on schema keys; ``needs_sample`` whether its type draws a
    distribution. All empty without a plot level: a layer's level is read
    only under one.
    """
    if figure_level is None or not keys:
        return {
            "level": None,
            "own": None,
            "inherits": None,
            "levels": [],
            "averages": [],
            "group_by": [],
            "coarser_than_figure": None,
        }
    if layer.group_by is not None:
        # A stored Group by is the level it is drawn at (its innermost key,
        # on keys nested for it: `partition.level_of`), with the plot's panel
        # keys (`partition.split_set`).
        stored = partition.split_set(layer.group_by, roles)
        layer = replace(layer, level=partition.level_of(stored, keys, figure_level), summary=False)
    deepest = keys[-1]
    cut = 0 if figure_level == WHOLE_DATASET else depths.get(figure_level, math.inf)
    inside = [key for key in keys if depths[key] > cut]
    if numeric:
        default = deepest
    elif needs_sample:
        # x needs a key and each mark a sample below it.
        default = inside[0] if len(inside) > 1 else figure_level
    else:
        default = inside[0] if inside else figure_level
    if default not in keys and default != WHOLE_DATASET:
        default = deepest
    # A stored Summary with no level is the old switch: the deepest key
    # averaged, so the mark is its parent (unchanged for a saved plot).
    if layer.summary and layer.level is None and mark_level is None and len(keys) > 1:
        default = keys[-2]
    inherits = mark_level if mark_level is not None else default
    effective = layer.level if layer.level is not None else inherits
    offered = ([WHOLE_DATASET] if figure_level == WHOLE_DATASET or not lead else []) + list(keys)
    levels = []
    for key in offered:
        own = level_depth(key, depths)
        reason = None
        if lead and own is not None and own < cut:
            reason = (
                f"There is one figure per {_per(figure_level)}, and this is the first shown layer, "
                f"which sets the figures: one mark cannot cover more than one figure. "
                f"Choose a higher \"One figure per\" first."
            )
        elif needs_sample and key == deepest:
            reason = f"One mark per {key} is one record, and this plot type draws a distribution of several. Choose a higher level."
        levels.append(
            {
                "level": key,
                "available": reason is None,
                "reason": reason,
                "averages": averaged_keys(key, keys, depths, _cut_for(cut, own, lead)),
                "group_by": partition.group_keys(key, keys, depths, _cut_for(cut, own, lead)),
            }
        )
    own_depth = level_depth(effective, depths)
    return {
        "level": effective,
        "own": layer.level,
        "inherits": inherits,
        "levels": levels,
        "averages": averaged_keys(effective, keys, depths, _cut_for(cut, own_depth, lead)),
        # The same choice as a SET (plan-layer-group-by-and-colour-by, 4d-1):
        # the keys that split this layer's marks.
        "group_by": partition.group_keys(effective, keys, depths, _cut_for(cut, own_depth, lead)),
        "coarser_than_figure": coarser_than_figure(
            replace(layer, level=effective), figure_level, depths, lead=lead
        ),
    }


def group_by_report(
    layer: "Layer",
    keys: list[str],
    depths: dict,
    figure_level: str | None,
    level: str | None,
    *,
    lead: bool,
    needs_sample: bool = False,
    colour: str | None = None,
    display: "Callable[[str], str]" = str,
    fields: "list[str] | None" = None,
    panels: "list[str] | None" = None,
) -> dict | None:
    """What the rail's "One line per" row (``Layer.group_by``) shows for ``layer``
    (plan-layer-group-by-and-colour-by, 4d-4), or None without a plot level:

    ``keys``
        The keys that split its marks, outermost first: its stored
        ``Layer.group_by``, else the set its ``level`` (the one in effect,
        from :func:`level_report`) means.
    ``stored``
        Whether the set is the layer's own (``Layer.group_by``) or still
        read from a level.
    ``figure_keys``
        The keys that make the figures. The first shown layer sets the
        figures, so these always split it and are not offered to it.
    ``offers``
        ``[{key, chosen, available, reason}]``: every key the layer can be
        split by. A layer drawn over another is offered the figure's keys
        too (leaving one out makes it coarser than the figure). A choice
        that would leave one record per mark is refused for a plot type
        that draws a distribution.
    ``averages``
        The offered keys not chosen: what one mark is the mean over.
    ``every_record``
        Whether nothing is averaged.
    ``label``
        ``partition.mark_label``: "One line per", the row's name.
    ``marks_text``
        ``partition.mark_sentence``: "One line per session: the mean over trial."
    ``unpainted``
        The key the layer is coloured by (``colour``) when its Group by
        leaves it out: colour is paint and never splits the marks (user
        decision 2026-12-12), so each mark mixes that key's levels and is
        drawn uncoloured. The rail offers to tick it. None otherwise.

    ``keys`` and ``depths`` are the layer's OWN reduction group's (its table
    is nested for its set). ``display`` is what a key is CALLED in the
    sentence (``LongTable.display_of``: a joined column reads
    ``Variable.column``); every list above holds the raw names.

    ``fields`` are the table's column factors a Group by may name
    (:func:`keyed_fields`: ``ColName`` once keys are read from the column
    names). Each is offered after the keys, innermost, and is chosen only
    when the STORED set names it: no level means "one mark per column", so
    a layer with nothing stored averages its columns."""
    if figure_level is None or not keys:
        return None
    cut = 0 if figure_level == WHOLE_DATASET else depths.get(figure_level, math.inf)
    figure_keys = [key for key in keys if depths[key] <= cut]
    offered = [key for key in keys if depths[key] > cut] if lead else list(keys)
    if layer.group_by is not None:
        named = set(layer.group_by) | (set(figure_keys) if lead else set())
    else:
        own = level_depth(level, depths)
        named = set(keys) if own is None else {key for key in keys if depths[key] <= own}
        if lead:
            named |= set(figure_keys)
    # The column factor(s): offered innermost, split only by a stored set.
    columns = [name for name in (fields or []) if name not in offered]
    offered = [*offered, *columns]
    named = (named - set(columns)) | (set(columns) & set(layer.group_by or ()))
    # The keys the plot draws a panel each for (``panels``: Figure > "One
    # panel per", the one owner of them) always split the marks, so they are
    # not a choice here: reported apart, never offered.
    panel_keys = [key for key in offered if key in set(panels or ())]
    everything = set(offered)
    offered = [key for key in offered if key not in panel_keys]
    chosen = [key for key in offered if key in named]
    averages = [key for key in offered if key not in named]
    unpainted = colour if colour in averages else None
    offers = []
    for key in offered:
        after = (set(chosen) ^ {key}) | set(panel_keys)
        reason = None
        if needs_sample and after == everything:
            reason = (
                f"Grouped by every key, one mark is one record, and a {layer.kind.label} "
                f"draws a distribution of several. Leave at least one key out."
            )
        offers.append({"key": key, "chosen": key in named, "available": reason is None, "reason": reason})
    # Line and mean ± spread are one plot type under a plot level (L2).
    mark = "line" if layer.kind is PlotKind.BAND else layer.kind.label
    report = {
        "keys": chosen,
        "stored": layer.group_by is not None,
        "figure_keys": figure_keys if lead else [],
        # Split by the figure's "One panel per": kept in the set a click
        # writes, never offered.
        "panel_keys": panel_keys,
        "offers": offers,
        "averages": averages,
        "every_record": not averages,
        "unpainted": unpainted,
        # The row's name, "One line per" (`partition.mark_label`, the owner).
        "label": partition.mark_label(mark),
        "marks_text": partition.mark_sentence(
            mark, [display(key) for key in chosen], [display(key) for key in averages]
        )
        + (
            f" Colour by {display(unpainted)} paints nothing: each mark mixes its levels. "
            f"Tick {display(unpainted)} to colour by it."
            if unpainted
            else ""
        ),
    }
    if unpainted:
        Log.info(
            "[partition] %s: coloured by %s, which its Group by leaves out: nothing is painted",
            layer.name, unpainted, layer=LAYER,
        )
    Log.debug(
        "[partition] %s offers: group by %s of %s (figure keys %s, panel keys %s, stored=%s)",
        layer.name, chosen, offered, report["figure_keys"], panel_keys, report["stored"], layer=LAYER,
    )
    return report


def figure_level_report(
    schema_keys: list[str], keys: list[str] | None, variable: str | None = None
) -> list[dict]:
    """What the rail's "One figure per" offers: ``[{level, available,
    reason}]``, the whole dataset first, then every schema key of the
    dataset, outermost first.

    ``keys`` are the keys the FIRST shown layer's data has (its fan-out is
    the plot's figures), or None for a plot with no data yet, when every
    level is possible. A key the data is not recorded at is greyed with the
    reason (L3): one figure per trial of a per-subject variable would be one
    figure per subject. The one owner of that list; the GUI builds none."""
    out = [{"level": WHOLE_DATASET, "available": True, "reason": None}]
    named = variable or "The first shown layer's variable"
    recorded = (
        "the whole dataset"
        if keys is not None and not [k for k in keys if k in schema_keys]
        else " × ".join(k for k in (keys or []) if k in schema_keys)
    )
    refused = []
    for key in schema_keys:
        reason = None
        if keys is not None and key not in keys:
            reason = f"{named} is recorded per {recorded}: it has no {key} to make one figure of."
            refused.append(key)
        out.append({"level": key, "available": reason is None, "reason": reason})
    Log.debug(
        "[figure_level] offered %s, refused %s%s",
        [e["level"] for e in out if e["available"]],
        refused,
        f": {named} is recorded per {recorded}" if refused else "",
        layer=LAYER,
    )
    return out
