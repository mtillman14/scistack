"""Which records share ONE mark: the partition of a layer's records.

Plan ``.claude/plan-layer-group-by-and-colour-by.md`` (user decisions,
2026-12-12). The one idea:

* a layer's marks are its records split by a SET of keys (its Group by,
  and what it is coloured by);
* records sharing a mark are averaged, and a mark holding one record is
  drawn as is. Averaging is never a setting: it is what is left over.

Until stage 4d-2 the set is still STORED as a level ("One line per
session": ``Layer.level``, ``PlotSpec.mark_level``), which is a cut in the
nested key order: the keys down to the level split the marks and the keys
below it are averaged. This module is the one place that knows a level and
a set are the same thing, in both directions:

* :func:`group_keys` / :func:`averaged_keys`: a level, as the set it means;
* :func:`lowered`: a set, as the nesting and the cut that draw it. Any set
  is a cut once its keys are nested first, which a plot may already do
  (``PlotSpec.key_order``, ``reduce.layers.reorder_keys``), so the
  reduction never needs to know a set from a level.

``model.levels`` (what a level means for roles, what the rail offers) asks
here for the set; nothing else works it out.
"""

from __future__ import annotations

from scistacklog import Log

from .spec import WHOLE_DATASET

LAYER = "scistackplot"


def level_depth(level: str | None, depths: dict) -> float | None:
    """The depth of a level: 0 for the whole dataset, None for no level or
    one this table does not have."""
    if level is None:
        return None
    if level == WHOLE_DATASET:
        return 0
    return depths.get(level)


def inside_keys(keys: list[str], depths: dict, cut: float) -> list[str]:
    """The keys drawn INSIDE a figure, outermost first: those below the
    figure's cut (``levels.figure_cut``). The keys at or above it are the
    figure itself."""
    return [key for key in keys if depths[key] > cut]


def averaged_keys(level: str | None, keys: list[str], depths: dict, cut: float) -> list[str]:
    """The keys inside a figure that a layer at ``level`` averages: every
    key below the level. ``[]`` for no level, or one this table lacks."""
    own = level_depth(level, depths)
    if own is None:
        return []
    return [key for key in inside_keys(keys, depths, cut) if depths[key] > own]


def group_keys(level: str | None, keys: list[str], depths: dict, cut: float) -> list[str]:
    """The SET a level means: the keys inside a figure that split a layer's
    marks, outermost first. Everything inside the figure that
    :func:`averaged_keys` does not average, so the two always partition
    :func:`inside_keys`. No level (or one this table lacks) is every key:
    every record is a mark."""
    averaged = set(averaged_keys(level, keys, depths, cut))
    return [key for key in inside_keys(keys, depths, cut) if key not in averaged]


def lowered(group: list[str], inside: list[str]) -> tuple[list[str], str | None]:
    """A set of keys as the machinery draws it: ``(nesting, level)``.

    ``nesting`` is ``inside`` with the grouped keys first (each side in the
    order it had), and ``level`` the last grouped key: cut there, the keys
    above are exactly ``group`` and the keys below are averaged. An empty
    group has no key to cut at: ``level`` is None and the caller names the
    figure's own level (one mark per figure).

    A group that is already a prefix of ``inside`` returns ``inside``
    unchanged: a level is the special case that needs no re-nesting.
    A name that is not in ``inside`` is ignored."""
    chosen = [key for key in inside if key in set(group)]
    rest = [key for key in inside if key not in set(group)]
    return [*chosen, *rest], (chosen[-1] if chosen else None)


def figure_nesting(figure_by: list[str], key_order: "list[str] | None") -> tuple[list[str], str]:
    """A SET of figure keys (``PlotSpec.figure_by``) as the machinery draws
    it: ``(key order, figure level)``. The set's keys come first, in the
    order the set lists them, then the rest of ``key_order`` as it was; the
    level is the set's last key, so the keys at or above the cut are exactly
    the set. An empty set is one figure of the whole dataset.

    The figure counterpart of :func:`lowered` (a layer's Group by), and THE
    one place a figure set becomes a level: ``PlotSpec.__post_init__`` calls
    it, so no reader of ``figure_level`` / ``key_order`` can see a set that
    was not lowered. Keys the order does not name follow in the dataset's
    order (``levels.ordered_keys``), all inside the figure."""
    chosen = list(dict.fromkeys(figure_by))
    order = [*chosen, *(key for key in (key_order or []) if key not in chosen)]
    level = chosen[-1] if chosen else WHOLE_DATASET
    Log.debug("[figure_by] figures per %s -> key order %s, level %s", chosen or "dataset", order, level, layer=LAYER)
    return order, level


def panel_keys(roles) -> list[str]:
    """The keys a plot STORES as a panel each (``PlotSpec.roles``, FACET), in
    the order stored."""
    return [name for name, role in (roles or {}).items() if str(getattr(role, "value", role)) == "facet"]


def split_set(group_by: "list[str] | None", roles) -> "list[str] | None":
    """The keys that split a layer's marks: its stored Group by AND every key
    the plot draws a panel each for. THE one statement of "a panel key always
    splits" (user decision 2026-12-13, replacing "a panel role only places a
    key the Group by already splits": "One panel per" showed a key ticked
    that "One line per" averaged, two owners of one question). Every reader
    of ``Layer.group_by`` asks here. None stays None: nothing is stored, and
    the level and roles say what one mark is."""
    if group_by is None:
        return None
    added = [key for key in panel_keys(roles) if key not in group_by]
    if added:
        Log.debug("[partition] group by %s: a panel per %s splits the marks too", list(group_by), added, layer=LAYER)
    return [*group_by, *added]


def level_of(group_by: list[str], keys: list[str], figure_level: str | None) -> str | None:
    """The level a stored Group by is drawn at, on a table already nested
    for it (:func:`nesting_for`): its innermost key. With no key of the
    table in it, one mark per figure: the figure's own level."""
    named = set(group_by)
    chosen = [key for key in keys if key in named]
    if chosen:
        return chosen[-1]
    return figure_level if figure_level is not None else WHOLE_DATASET


def nesting_for(group_by: "list[str] | None", nesting: list[str], figure_level: str | None) -> list[str]:
    """``nesting`` (a plot's keys, outermost first, in its own order)
    re-nested so that ``group_by`` is a cut: the keys that make the figures
    stay outermost, then the grouped keys inside a figure, then the keys
    averaged. ``nesting`` itself when nothing is said (None), and unchanged
    whenever the set already is a cut (every level)."""
    if group_by is None:
        return nesting
    at = nesting.index(figure_level) + 1 if figure_level in nesting else 0
    inside, _ = lowered(group_by, nesting[at:])
    return [*nesting[:at], *inside]


def colour_of(spec, layer) -> "str | None":
    """The factor whose levels paint ``layer``'s marks: its own Colour by
    (``Layer.colour_by``, read through ``slots.colour_by_of``), else the
    figure's (``PlotSpec.color``). THE one place the two are weighed:
    ``compiled.compile_spec`` asks it once per reduction group and writes the
    answer to ``CompiledSpec.color``, which every reader below reads."""
    from .slots import colour_by_of

    own = colour_by_of(layer) if layer is not None else None
    factor = own[0] if own is not None else spec.color
    Log.debug(
        "[partition] %s: coloured by %s (%s)",
        getattr(layer, "name", None),
        factor,
        "its own" if own is not None else "the figure's" if factor is not None else "nothing",
        layer=LAYER,
    )
    return factor


def mark_label(mark: str) -> str:
    """The name of a layer's set of grouping keys, in the rail's words: "One
    line per" / "One bar per". The ticked keys complete the sentence ("One
    line per session"). It replaced "Group by" (user decision 2026-12-13),
    which also reads as "cluster by session and still draw every trial", the
    opposite of what a ticked key does. The one place the name is made:
    :func:`mark_sentence` starts with it and the rail shows it as the label."""
    return f"One {mark} per"


def mark_sentence(mark: str, group: list[str], averaged: list[str]) -> str:
    """What one mark is, in the rail's words. The keys it is grouped by come
    first, because that is how a plot is thought of ("one line per side"),
    and what is averaged is what is left over: ``"One line per record:
    nothing is averaged."`` / ``"One line per side: the mean over trial,
    cycle."`` / ``"One line per figure: the mean over trial."`` (grouped by
    no key inside the figure)."""
    if not averaged:
        return f"{mark_label(mark)} record: nothing is averaged."
    return f"{mark_label(mark)} {', '.join(group) or 'figure'}: the mean over {', '.join(averaged)}."


def describe(name: object, level: str | None, keys: list[str], depths: dict, cut: float) -> tuple[list[str], list[str]]:
    """``(group, averaged)`` for a layer at ``level``, logged: the one line
    that says what partitions a layer's records, apart from what paints it."""
    group = group_keys(level, keys, depths, cut)
    averaged = averaged_keys(level, keys, depths, cut)
    Log.debug(
        "[partition] %s: marks per %s, averaged over %s (stored as level %s)",
        name, group or "figure", averaged or "nothing", level, layer=LAYER,
    )
    return group, averaged
