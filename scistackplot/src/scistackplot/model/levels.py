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

A layer COARSER than the figure (one call per session, one figure per trial)
is allowed (decision D6): its reduction group fans out at its own level and
``reduce.compose`` draws it in every figure it covers. The FIRST shown layer
cannot be: its fan-out is the plot's figures, so it is drawn from each
figure's own records and the report says so.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

from scistacklog import Log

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


def level_depth(level: str | None, depths: dict) -> float | None:
    """The schema depth of a level: 0 for the whole dataset, None for no
    level or one this table does not have."""
    if level is None:
        return None
    if level == WHOLE_DATASET:
        return 0
    depth = depths.get(level)
    return None if depth is None else depth


def figure_cut(spec, depths: dict) -> float:
    """The depth at or above which keys are separate figures for ``spec``'s
    reduction group: the plot level's, or the layer level's when this group
    is an overlay COARSER than the figure (module docstring)."""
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
        Log.info(
            "[level] %s (per %s) is coarser than the figure (per %s): drawn in every figure it covers",
            getattr(spec, "drawn_layer_names", None) or "layer",
            spec.level,
            figure,
            layer=LAYER,
        )
        return own
    return cut


def inside_roles(spec, inside: list[str], depths: dict, colour: str | None) -> dict[str, Role]:
    """The role of every key drawn INSIDE a numeric figure, for ``spec``'s
    reduction group (its ``summary`` and ``level``):

    * the colour key is a coloured GROUP layer, whatever else it is;
    * the keys the group AVERAGES are COLLAPSE: none for a drawing function;
      for a summarising one every key below its level, or the deepest key
      alone when it has no level;
    * the MARK key is drawn one mark each on the same axes (GROUP): the
      deepest key for a drawing function, the level itself for a summarising
      one (one band per session);
    * every other key is a panel (FACET).
    """
    if not inside:
        return {}
    deepest = inside[-1]
    own = level_depth(getattr(spec, "level", None), depths)
    if not spec.summary:
        averaged: list[str] = []
        mark: str | None = deepest
    elif own is None:
        averaged, mark = [deepest], None
    else:
        averaged = [key for key in inside if depths[key] > own]
        mark = spec.level if spec.level in inside else None
    roles: dict[str, Role] = {}
    for key in inside:
        if key == colour:
            roles[key] = Role.GROUP
        elif key in averaged:
            roles[key] = Role.COLLAPSE
        elif key == mark:
            roles[key] = Role.GROUP
        else:
            roles[key] = Role.FACET
    return roles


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


def level_report(layer: "Layer", keys: list[str], depths: dict, figure_level: str | None, *, lead: bool) -> dict:
    """What the rail's "Call once per" shows for ``layer``:

    ``level``
        The level in effect: the layer's own, else the function's default
        (the deepest key; its parent for a summarising function).
    ``levels``
        ``[{level, available, reason}]`` for every key, outermost first.
    ``coarser_than_figure``
        :func:`coarser_than_figure`'s sentence, or None.
    ``summary_reason``
        Why a summarising function cannot be drawn by this layer as things
        stand, or None.
    ``summary_level``
        The level choosing a summarising function sets on this layer: its
        own when that leaves something to average, else the deepest key's
        parent. None when there is nothing to choose.

    All empty without a plot level: a layer's level is read only under one.
    """
    if figure_level is None or not keys:
        return {
            "level": None,
            "levels": [],
            "coarser_than_figure": None,
            "summary_reason": None,
            "summary_level": None,
        }
    deepest = keys[-1]
    summarising = layer.summary or summarises(layer.kind)
    levels = []
    for key in keys:
        reason = None
        if summarising and key == deepest:
            reason = f"One call per {key} gets one record: there is nothing to average. Choose Line, or a higher level."
        levels.append({"level": key, "available": reason is None, "reason": reason})
    parent = keys[-2] if len(keys) > 1 else None
    default = parent if summarising else deepest
    cut = 0 if figure_level == WHOLE_DATASET else depths.get(figure_level, math.inf)
    inside = [key for key in keys if depths[key] > cut]
    summary_reason = None
    if len(keys) < 2:
        summary_reason = f"With {deepest} as the only key there is nothing to average over."
    elif lead and not inside:
        summary_reason = (
            f"This is the first shown layer, which sets the figures: with one figure per "
            f"{figure_level} each figure has one record, so there is nothing to average. "
            f"Choose a higher \"One figure per\", or drag another layer to the top."
        )
    return {
        "level": layer.level if layer.level is not None else default,
        "levels": levels,
        "coarser_than_figure": coarser_than_figure(layer, figure_level, depths, lead=lead),
        "summary_reason": summary_reason,
        "summary_level": layer.level if layer.level not in (None, deepest) else parent,
    }
