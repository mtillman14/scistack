"""
Role assignment: defaults, completion, validation — and the two orders that
follow from an assignment.

Every factor carries exactly one :class:`~scistackplot.model.spec.Role`. Enforcing
that here — once, in the library — is what lets the GUI be a thin renderer of
whatever ``capability.available_plots`` returns instead of re-deriving the
invariant in TypeScript.

Two orders are derived here and nowhere else (docs/claude/grouping-and-collapse.md):

* :func:`collapse_order` — which ``COLLAPSE`` keys average away first. Deepest
  first, so "trial within subject, then subject" — and the LAST one is the
  **sample** (:func:`sample_key`) the kind's statistic is computed over.
* :func:`grouping_layers` — how the ordered ``GROUP`` list (innermost first)
  reads for a kind: which layers are nested x ticks and which are series.
  The list is the user's; the reading is the kind's; both are decided here so
  ``reduce``, ``xaxis``, ``ylimits`` and ``codegen`` cannot disagree.
"""

from __future__ import annotations
from .boundary import takes_compiled

import math
from dataclasses import dataclass, field, replace

from scistacklog import Log

from ..reduce.categorical import (
    LEVEL_FACTOR,
    categorical_mode,
    categorical_problem,
    is_categorical_measure,
)
from ..reduce.legendplace import legend_place_problem
from ..reduce.panels import y_titles_problem
from .shape import Shape
from ..reduce.stacking import stacks
from .spec import (
    BAR_KINDS,
    CONTINUOUS_X_KINDS,
    WHOLE_DATASET,
    UNIVARIATE_KINDS,
    MAX_X_LAYERS,
    OVERLAY_KINDS,
    CategoricalStat,
    PlotKind,
    PlotSpec,
    Role,
)
from .table import LongTable
from ..reduce.temporal import BAR_REASON, normalize_mode
from ..reduce.panel_assignment import PANEL_FACTOR
from .compiled import LAYER_FACTOR
from ..reduce.weights import weight_problem

LAYER = "scistackplot"

#: A table with more fields than this opens on its first field alone
#: (``default_spec``); at or below it every field opens faceted.
WIDE_FIELD_LIMIT = 24


class RoleError(ValueError):
    """An invalid role assignment. Message names the one-line fix."""


@dataclass(frozen=True)
class Assignment:
    """Roles plus the two things a roles dict cannot carry: the grouping order
    and which grouping layer is coloured.

    The unit ``default_assignment`` returns and ``roles_for_kind`` suggests —
    a kind re-defaulting a figure has to say all three at once, or the GUI
    would apply the roles and be left with a stale order and a colour naming a
    factor that no longer groups.
    """

    roles: dict[str, Role] = field(default_factory=dict)
    #: Innermost first; only ``GROUP`` holders, every one of them.
    groups: list[str] = field(default_factory=list)
    color: str | None = None
    #: A suggestion under a plot level moves the LEVEL instead of writing
    #: roles (:func:`roles_for_kind`); None = leave the spec's level alone.
    figure_level: str | None = None

    def apply(self, spec: PlotSpec) -> PlotSpec:
        moved = {} if self.figure_level is None else {"figure_level": self.figure_level}
        return replace(
            spec, roles=dict(self.roles), groups=list(self.groups), color=self.color, **moved
        )

    def to_dict(self) -> dict:
        out = {
            "roles": {name: str(role) for name, role in self.roles.items()},
            "groups": list(self.groups),
            "color": self.color,
        }
        if self.figure_level is not None:
            out["figure_level"] = self.figure_level
        return out


# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------


def _plain(table: LongTable):
    return [f for f in table.factors if not f.is_variant and not f.is_field]


def _deepest(names: list[str], table: LongTable) -> str | None:
    """The deepest of ``names`` by ``factor_depths`` — a schema key
    preferred over a joined factor variable at the same depth, since the key
    is what the record is actually stored under. None if ``names`` is empty."""
    if not names:
        return None
    depths = table.factor_depths
    return max(
        names,
        key=lambda n: (
            depths.get(n) if depths.get(n) is not None else -1,
            n in table.schema_levels,
        ),
    )


def default_assignment(
    table: LongTable, measure: str | None = None, *, shape: Shape | None = None
) -> Assignment:
    """
    A reasonable starting assignment for a freshly opened table.

    **Granular and fast** (user, 2026-09-17): the finest split first, and the
    user pools deliberately.

    * **A scalar measure** groups its own level — the deepest schema key
      present, ``trial`` for a trial-level variable — and iterates everything
      else: one mark per trial, one figure per (subject, session, speed).
      Nothing is collapsed, so the bar has no error bars and the distribution
      kinds stay greyed out until the user collapses something; the
      greyed-out reason says exactly that.
    * **A 1-D or 2-D measure opens on ONE record**: every schema key is
      ITERATE, nothing grouped. Decided 2026-09-13 for the opening cost — a
      variable of 419 records x 10 fields x 41 k samples opened as a band over
      all 174 M samples (15 s once the reductions were in numpy, minutes
      before), where one record's figure resolves in 0.4 s. The fan-out
      navigator steps through the rest, and pooling is one role change away.

    Either way a variant factor becomes the innermost, COLOURED grouping
    layer so that two pipeline variants are visibly separated on first render
    rather than silently overplotted, and a struct's fields become one subplot
    each.

    ``shape`` overrides what the table says the measure holds. That is for the
    one caller who knows better: a 1-D measure drawn by a scalar kind is
    cell-collapsed before it is plotted, so it should open the way a SCALAR
    measure does (:func:`roles_for_kind`).
    """
    measure = measure or (table.measure_names[0] if table.measures else None)
    if shape is None:
        shape = table.shape_of(measure) if measure else Shape.UNKNOWN
    if shape is Shape.CATEGORICAL:
        # A text measure opens on its count per category (user, 2026-11-01).
        return categorical_assignment(
            table, measure, PlotKind.BAR, CategoricalStat.COUNT
        )

    roles: dict[str, Role] = {}
    groups: list[str] = []
    color: str | None = None
    variants = [f for f in table.factors if f.is_variant and len(f.levels) > 1]
    fields = [f for f in table.factors if f.is_field]
    plain = _plain(table)

    # A struct/dict variable's fields are parallel quantities (13 muscles, say),
    # not levels of one condition: one subplot each, never one overplotted axis.
    for factor in fields:
        roles[factor.name] = Role.FACET

    if variants:
        roles[variants[0].name] = Role.GROUP
        groups.append(variants[0].name)
        color = variants[0].name
        # FACET for the rest. A second variant factor (a filter cutoff AND two
        # versions of the producing function's source) is kept apart the same
        # way the first one is, just on another channel.
        for extra in variants[1:]:
            roles[extra.name] = Role.FACET

    if shape in (Shape.SERIES_1D, Shape.MATRIX_2D):
        for factor in plain:
            roles[factor.name] = Role.ITERATE
    else:
        own_level = _deepest([f.name for f in plain], table)
        for factor in plain:
            roles[factor.name] = Role.GROUP if factor.name == own_level else Role.ITERATE
        if own_level is not None:
            groups.append(own_level)

    return Assignment(roles=roles, groups=groups, color=color)


def categorical_assignment(
    table: LongTable,
    measure: str | None,
    kind: PlotKind,
    stat: CategoricalStat,
) -> Assignment:
    """The assignment a TEXT measure opens with for ``kind`` (and ``stat``,
    read through ``categorical.mode_for_kind``) — one click from any plot
    type to a picture that means something. Collapse is POOL for a text
    measure, so "every schema key collapsed" is "the whole dataset in one
    bucket".

    * **count / proportion bar** (the opening view, user 2026-11-01): one
      coloured bar per category (:data:`LEVEL_FACTOR` grouped and
      coloured), every schema key collapsed — for a proportion the
      outermost (subject) is the sample, so each subject gives one %;
    * **heatmap**: categories × the outermost key, the rest collapsed;
    * **proportion spaghetti**: one line per outermost key across the next,
      the categories as brackets, the rest collapsed;
    * **strip of categories**: every key collapsed — every record drawn;
    * **spaghetti of categories**: one line per outermost key across the
      next and nothing collapsed (text cannot be averaged), the rest
      separate figures.

    Variants and struct fields are kept apart exactly as
    :func:`default_assignment` keeps them.
    """
    from ..reduce.categorical import mode_for_kind

    mode = mode_for_kind(kind, stat)
    roles: dict[str, Role] = {}
    groups: list[str] = []
    color: str | None = None
    variants = [f for f in table.factors if f.is_variant and len(f.levels) > 1]
    for factor in table.factors:
        if factor.is_field:
            roles[factor.name] = Role.FACET
    if variants:
        roles[variants[0].name] = Role.GROUP
        groups.append(variants[0].name)
        color = variants[0].name
        for extra in variants[1:]:
            roles[extra.name] = Role.FACET

    depths = table.factor_depths
    keys = sorted(
        (f.name for f in _plain(table) if f.name != LEVEL_FACTOR),
        key=lambda name: depths.get(name) if depths.get(name) is not None else math.inf,
    )
    # Outermost first: `keys[0]` is subject, `keys[1]` session.
    if mode is CategoricalStat.VALUE:
        if kind is PlotKind.SPAGHETTI and len(keys) >= 2:
            lines, along = keys[0], keys[1]
            for name in keys:
                roles[name] = Role.ITERATE
            roles[lines] = roles[along] = Role.GROUP
            groups = [lines, along, *groups]
        else:
            for name in keys:
                roles[name] = Role.COLLAPSE
        return Assignment(roles=roles, groups=groups, color=color)

    for name in keys:
        roles[name] = Role.COLLAPSE
    roles[LEVEL_FACTOR] = Role.GROUP
    if kind is PlotKind.HEATMAP and keys:
        roles[keys[0]] = Role.GROUP
        groups = [LEVEL_FACTOR, keys[0], *groups]
    elif kind is PlotKind.SPAGHETTI and len(keys) >= 2:
        roles[keys[0]] = roles[keys[1]] = Role.GROUP
        groups = [keys[0], keys[1], LEVEL_FACTOR, *groups]
    else:
        groups = [LEVEL_FACTOR, *groups]
        color = color or LEVEL_FACTOR
    return Assignment(roles=roles, groups=groups, color=color)


@takes_compiled
def categorical_roles_for(
    spec: PlotSpec, table: LongTable, kind: PlotKind, stat: CategoricalStat | None = None
) -> Assignment | None:
    """:func:`roles_for_kind` for a text measure: the assignment ``kind``
    (at ``stat``, default the spec's) opens with, or None to keep the current
    one. Re-defaults **only an untouched default** — the current assignment
    equal to :func:`categorical_assignment` for the current kind and stat —
    so a role the user set is never overwritten."""
    measure = spec.y_measure
    stat = stat or spec.categorical.stat
    current = categorical_assignment(table, measure, spec.kind, spec.categorical.stat)
    if Assignment(spec.roles, spec.groups, spec.color) != current:
        return None
    proposed = categorical_assignment(table, measure, kind, stat)
    return None if proposed == current else proposed


def default_roles(
    table: LongTable, measure: str | None = None, *, shape: Shape | None = None
) -> dict[str, Role]:
    """The roles half of :func:`default_assignment`."""
    return default_assignment(table, measure, shape=shape).roles


# ---------------------------------------------------------------------------
# Completion
# ---------------------------------------------------------------------------


@takes_compiled
def complete_assignment(spec: PlotSpec, table: LongTable) -> Assignment:
    """
    Every factor in ``table`` mapped to a role, the grouping order reconciled,
    and the colour checked against it.

    Factors the spec doesn't mention default to **ITERATE**: a factor that
    appeared after the spec was saved fans out visibly rather than pooling
    silently. This is what let ``iterate_ancestors`` (the promotion of FREE
    ancestors of an iterated key) be deleted — there is no silent role left to
    defend against.

    Two exceptions, both because ITERATE would hide the comparison the user
    just built:

    * the synthetic ``Variant`` factor once it has more than one level becomes
      the innermost grouping layer and takes the colour if nothing has it —
      the user named two variants to see them side by side;
    * ``Variable`` (several variables in one figure) becomes FACET: "two mean
      ± error plots", one panel each, the shape the request came in as.

    ``color`` is kept only if it names a grouping layer; otherwise it is
    dropped here (``validate`` still refuses the spec — dropping is for the
    consumers that must draw something, e.g. the capability report).
    """
    roles = {name: role for name, role in spec.roles.items() if table.has_factor(name)}

    # The plot level ("one figure per subject") derives a role for every
    # schema key the spec left unset. An explicit role wins: it says WHERE a
    # key the layer is grouped by goes (on the axes, or a panel each). It
    # never makes a key split the marks: Group by alone does that (user
    # decision 2026-12-12), so a key the layer's Group by averages stays
    # averaged whatever arrangement is stored for it.
    if spec.figure_level is not None:
        partitioned = getattr(spec, "level", None) is not None
        for name, role in figure_level_roles(spec, table).items():
            said = roles.get(name)
            if partitioned and role is Role.COLLAPSE and said in (Role.FACET, Role.GROUP):
                Log.debug(
                    "[partition] %s is arranged as %s but the Group by averages it: averaged",
                    name, said.value, layer=LAYER,
                )
                roles[name] = Role.COLLAPSE
            elif (
                said not in (None, role, Role.FACET, Role.GROUP)
                and name in getattr(spec, "split_fields", ())
            ):
                # The layer's "One ... per" splits the marks by this column
                # factor (a panel each by default), and a role stored for it
                # says otherwise. The stored role wins; said aloud because the
                # rail shows the factor ticked under "One panel per" for any
                # stored role but GROUP (2026-12-13: no panels, cause not found).
                Log.warn(
                    "[partition] %s splits the marks (%s by default) but the plot stores the "
                    "role %s for it: drawn as %s. Stored roles: %s",
                    name, role.value, said.value, said.value,
                    {key: value.value for key, value in roles.items()}, layer=LAYER,
                )
            roles.setdefault(name, role)

    defaulted_variant: str | None = None
    for factor in table.factors:
        if factor.name in roles:
            continue
        if factor.name == LAYER_FACTOR and (
            len(factor.levels) > 1 or getattr(spec, "composed", False)
        ):
            # Two or more layers: one series each, coloured (unless a Colour
            # by key is set: then the key paints every layer). A group of a
            # composed plot (reduce.compose) colours even its ONE layer, so
            # every layer of the figure is told apart in one legend.
            roles[factor.name] = Role.GROUP
            defaulted_variant = factor.name
            continue
        roles[factor.name] = Role.ITERATE

    groups = spec.ordered_groups(roles, table.factor_depths)
    placed = defaulted_variant in (getattr(spec, "key_order", None) or [])
    if defaulted_variant is not None and defaulted_variant in groups and not placed:
        # Innermost, whatever the depth rule said: the comparison sits inside
        # every tick. Unless the plot's own order places the layers
        # (``PlotSpec.key_order`` naming ``Layer``): ``ordered_groups`` did.
        groups = [defaulted_variant, *[g for g in groups if g != defaulted_variant]]

    color = spec.color if paints(spec.color, roles) else None
    if color is None and defaulted_variant is not None:
        color = defaulted_variant
    return Assignment(roles=roles, groups=groups, color=color)


def default_figure_level(
    table: LongTable, measure: str, *, shape: Shape | None = None, kind: "PlotKind | None" = None
) -> str | None:
    """The plot level a variable opens on (layers plan, Stage 5): the one
    owner of "how many figures does a fresh plot make".

    * **1-D / 2-D** → the deepest key: one figure per record, the cheap
      opening decided 2026-09-13 (one record resolves in 0.4 s where the
      whole variable took minutes).
    * **Scalar** → the key above the deepest: one figure per (subject, …),
      the variable's own records side by side inside it; a variable with
      one key (or none) opens on the whole dataset.
    * **Categorical (text)** → None: it opens on its count bar
      (:func:`categorical_assignment`), which picks its own roles.

    A ``kind`` that needs a sample (box, violin, band, histogram, KDE) on a
    scalar figure goes one key further up, so one key inside the figure is x
    and the next is averaged into each mark (``figure_level_roles``). ``shape``
    overrides the table's (a 1-D measure drawn by a scalar kind is collapsed
    per record first: it opens like a scalar).

    Opening from ▦ Data overrides this (``layers.ts openedAtFigure``).
    """
    shape = shape or table.shape_of(measure)
    if shape is Shape.CATEGORICAL:
        return None
    keys = hierarchy_keys(table)
    if not keys:
        return WHOLE_DATASET
    depths = table.factor_depths
    if shape in (Shape.SERIES_1D, Shape.MATRIX_2D):
        return keys[-1]
    # How many schema depths must sit inside the figure: x, plus a sample.
    inside = 2 if kind in SAMPLE_NEEDING_KINDS else 1
    levels = sorted({depths[k] for k in keys})
    if len(levels) <= inside:
        return WHOLE_DATASET
    cut = levels[-(inside + 1)]
    return [k for k in keys if depths[k] == cut][-1]


def hierarchy_keys(table: LongTable) -> list[str]:
    """The keys a plot level can sort: plain factors with a schema depth
    (schema keys and joined factor variables), outermost first. Variant
    axes, struct fields keep their own rules."""
    depths = table.factor_depths
    keys = [
        f.name
        for f in _plain(table)
        if depths.get(f.name) is not None
    ]
    return sorted(keys, key=lambda name: (depths[name], keys.index(name)))


@takes_compiled
def is_numeric_plot(spec: PlotSpec, table: LongTable) -> bool:
    """A NUMERIC plot draws marks along a number line (a 1-D measure's index,
    or an x measure); a CATEGORICAL one puts schema keys on x. The plot level
    sorts the keys inside a figure differently for the two (decisions 5, 11).

    The DRAWN shape decides (``cell.effective_shape``): a 1-D measure drawn
    by a scalar kind (violin, box, point) is collapsed to one value per record
    first, so its figure is categorical — sorted as numeric, its sessions
    became panels and its trials shaded lines instead of x and the sample."""
    from ..reduce.cell import effective_shape

    if spec.x_measure is not None:
        return True
    measure = spec.y_measure
    return measure in table.measure_names and effective_shape(spec, table) is Shape.SERIES_1D


@takes_compiled
def figure_level_roles(spec: PlotSpec, table: LongTable) -> dict[str, Role]:
    """The roles ``spec.figure_level`` implies for every hierarchy key.

    The one owner of "one figure per …" (plan-plot-studio-layers-and-levels,
    Stage 3; docs/claude/plot-studio-vs-ggplot2.md, "How the two models meet"):

    * keys at or above the level → ITERATE, one figure per location;
    * keys below it are drawn INSIDE the figure:

      - **numeric** plots (1-D, x–y): the colour key (``spec.color``, chosen by
        the user, never automatic) is a coloured GROUP layer; the deepest key is
        the sample, drawn one mark each (GROUP, shaded) or averaged when
        ``spec.summary`` (COLLAPSE); every other key is a panel (FACET);
      - **categorical** plots: keys the spec puts on x (explicit GROUP) stay
        there, and when it names none the outermost key inside the figure is
        x; every leftover key is averaged over (COLLAPSE), so the sample is
        the outermost averaged key.

    Callers merge with ``setdefault``: an explicit role in ``spec.roles``
    wins. Returns ``{}`` when the level is None.
    """
    level = spec.figure_level
    if level is None:
        return {}
    from . import levels as layer_levels

    keys = hierarchy_keys(table)
    depths = table.factor_depths
    # The plot level's depth, or this group's own level when it is an overlay
    # coarser than the figure (``model.levels``, the owner of a layer's level).
    cut = layer_levels.figure_cut(spec, depths)
    above = [k for k in keys if depths[k] <= cut]
    inside = [k for k in keys if depths[k] > cut]
    derived: dict[str, Role] = {k: Role.ITERATE for k in above}

    from ..reduce.cell import effective_shape

    numeric = is_numeric_plot(spec, table)
    colour = spec.color if spec.color in inside else None
    shade: list[str] = []
    average: list[str] = []
    x_keys: list[str] = []
    panels: list[str] = []
    if numeric and inside:
        deepest = inside[-1]
        # What this group's function averages and what it draws one mark
        # each (its Individual / Summary and its "Call once per" level).
        derived.update(layer_levels.inside_roles(spec, inside, depths, colour))
        shade = [deepest] if deepest != colour and not spec.summary else []
        average = [k for k in inside if derived[k] is Role.COLLAPSE]
        panels = [k for k in inside if derived[k] is Role.FACET]
    elif inside:
        x_keys = [k for k in inside if spec.roles.get(k) is Role.GROUP]
        # "One mark per <key>" (model.levels, levels-first plan): every key
        # from below the figure level down to the layer's level is a nested
        # x tick, the keys below it are averaged into each mark.
        on_keys = effective_shape(spec, table) in (Shape.SCALAR, Shape.CATEGORICAL)
        ticks = layer_levels.tick_keys(spec, inside, depths, MAX_X_LAYERS) if on_keys and not x_keys else None
        if ticks is not None:
            x_keys, panels = ticks
        elif not x_keys and on_keys:
            x_keys = [inside[0]]
        for key in inside:
            derived[key] = (
                Role.GROUP if key in x_keys else Role.FACET if key in panels else Role.COLLAPSE
            )
        average = [k for k in inside if derived[k] is Role.COLLAPSE]

    Log.debug(
        "[figure_level] level=%s mode=%s iterate=%s inside=%s x=%s colour=%s "
        "shade=%s panels=%s average=%s (explicit roles win: %s) call_once_per=%s",
        level,
        "numeric" if numeric else "categorical",
        above,
        inside,
        x_keys,
        colour,
        shade,
        panels,
        average,
        sorted(k for k in spec.roles if k in keys) or "none",
        getattr(spec, "level", None),
        layer=LAYER,
    )
    # A dict/struct variable's fields (ColName) are parallel quantities, one
    # panel each, exactly as `default_assignment` places them. Under a level
    # they are drawn INSIDE the figure: setting a level clears the spec's
    # roles, and the completion default (ITERATE) would otherwise turn
    # "one figure per subject" into one figure per subject AND dict key.
    fields = [f.name for f in table.factors if f.is_field]
    # A table whose column names were read as keys (PlotSpec.derived_keys):
    # those keys now say how its columns are split, so the column factor is
    # averaged within each mark like any key a Group by leaves out, instead
    # of one panel per column.
    # ... unless the column factor splits the marks too
    # (``levels.split_fields``): the layer's "One line per" names it, or the
    # figure draws a panel each for it. Then each column is its own mark, on
    # the same axes: where a key goes is Figure > "One panel per" alone (a
    # stored FACET role), so ticking it in "One line per" never makes panels
    # (user, 2026-12-13: the two controls must not answer one question; until
    # then a ticked column factor was a panel each by default).
    keyed = set(layer_levels.keyed_fields(table))
    split = set(getattr(spec, "split_fields", ()))
    for name in fields:
        derived[name] = Role.FACET if name not in keyed else Role.GROUP if name in split else Role.COLLAPSE
    if fields:
        Log.debug(
            "[figure_level] fields=%s -> %s", fields,
            "panels" if not keyed
            else "one mark per column, on the same axes unless a panel each is stored" if split & keyed
            else "averaged (keys read from their names)",
            layer=LAYER,
        )
    if table.has_factor(PANEL_FACTOR):
        # Each layer's panel (reduce.panel_assignment): rows sharing one are
        # told apart by Variant, which keeps its own default (GROUP, coloured
        # when nothing else is).
        derived[PANEL_FACTOR] = Role.FACET
    return derived


@takes_compiled
def complete_roles(spec: PlotSpec, table: LongTable) -> dict[str, Role]:
    """The roles half of :func:`complete_assignment`."""
    return complete_assignment(spec, table).roles


@takes_compiled
def fanout_keys(spec: PlotSpec, table: LongTable) -> list[str]:
    """
    The factors this spec fans out over, **in the order the figures run**.

    Ordered by the table's declared factor order — for a scidb source that is
    variants, then schema keys outermost-first — and NOT by the order the roles
    dict happens to hold. Dict order is whichever role the user clicked first,
    so assigning ``trial`` before ``subject`` produced a trial-major fan-out:
    figures ordered trial-1-subject-1, trial-1-subject-2, …, which makes the
    exported ``PathOutput`` template and the panel's next/previous arrows both
    run in an order nobody asked for.

    One definition, used by ``reduce.resolve`` (the interactive fan-out) and by
    ``scistackplotdb.endpoint`` (the ``for_each`` iteration keys), because those
    two disagreeing is this layer's worst failure — see
    ``scistackplotdb/tests/test_fanout_parity.py``.
    """
    roles = complete_roles(spec, table)
    order = table.factor_names
    names = [
        name
        for name, role in roles.items()
        if role is Role.ITERATE and table.has_factor(name)
    ]
    return sorted(names, key=order.index)


# ---------------------------------------------------------------------------
# The collapse chain
# ---------------------------------------------------------------------------


def collapse_order(roles: dict[str, Role], table: LongTable) -> list[str]:
    """
    The ``COLLAPSE`` factors in the order they average away: **deepest first**.

    With ``[subject, session, trial]`` and subject and trial both collapsed,
    trial averages within each subject first, then subject — so each subject
    counts once however many trials it has. Field factors (``ColName``) sit
    inside a record and go first of all; a joined factor variable carries the
    depth of the key it hangs off (``FactorInfo.depth``) and collapses with
    it; a key derived from another sits just above its source (``reduce.derived_keys``),
    so the source averages away before it; a factor with no
    depth is not in the hierarchy and goes last.

    The LAST entry is the sample (:func:`sample_key`). One owner, read by
    ``reduce``, ``reducer``, ``ylimits`` and ``codegen``: a chain computed two
    ways is a preview that disagrees with its own export.
    """
    depths = table.factor_depths
    fields = {f.name for f in table.field_factors}
    names = [
        name
        for name, role in roles.items()
        if role is Role.COLLAPSE and table.has_factor(name)
    ]

    def rank(name: str) -> tuple[int, int]:
        if name in fields:
            return (0, 0)
        depth = depths.get(name)
        return (1, -depth) if depth is not None else (2, 0)

    ordered = sorted(names, key=rank)  # stable: equal ranks keep declaration order
    if ordered:
        Log.debug(
            "collapse order %s (sample = %s)", ordered, ordered[-1], layer=LAYER
        )
    return ordered


def sample_key(roles: dict[str, Role], table: LongTable) -> str | None:
    """The outermost collapsed key — whose per-level values, after every
    inner collapse, are the sample the kind's statistic is computed over.
    None when nothing is collapsed: a bar of single values, no error bar."""
    order = collapse_order(roles, table)
    return order[-1] if order else None


#: Kinds that draw each level of the SAMPLE as its own polyline — one line
#: per subject, inside its colour / dash (seaborn's ``units=``). A line needs
#: one y per x within a series, so without this the sample's rows would share
#: one series id and the line would zigzag between subjects at every x.
#: (Schema-level parity, user 2026-09-19: every kind draws the sample rows;
#: none averages them further. The kinds that did — scatter, strip, line,
#: spaghetti — were ``MEAN_DRAWING_KINDS``, deleted.)
UNIT_KINDS = (PlotKind.LINE, PlotKind.SPAGHETTI)

#: Kinds drawn OVER a sample — a distribution, an error band, a histogram's
#: counts — and so refused until some factor is collapsed
#: (``kind_requirement``; ``with_requirements_for`` supplies one).
SAMPLE_NEEDING_KINDS = (PlotKind.BOX, PlotKind.VIOLIN, PlotKind.BAND, *UNIVARIATE_KINDS)


def line_recurrence(
    table: LongTable, keys: list[str], span: str | None, brackets: list[str] = ()
) -> tuple[bool | None, str]:
    """Whether an identity made of ``keys`` recurs across the levels of the
    ``span`` layer — so its points can be joined into a line — and why.

    THE one rule every line drawn across the x axis reads (``overlay_join``
    for "Show sample", ``spaghetti_sample_repeats`` for the spaghetti's own
    polylines). A line spans the **innermost tick layer only** (user
    decision 2026-09-21, ``.claude/plan-sample-line-span.md``): the outer
    layers — the ``brackets`` — are part of the identity, never crossed, so
    the question is only ever "does this identity have a value at every
    level of the span, inside one bracket?". Answered from the schema
    hierarchy (``LongTable.factor_depths``):

    * the span is a schema key deeper than the identity's deepest key — a
      subject has a value at every session: **True**;
    * at or above it — a trial belongs to one session: **False**;
    * the span has no depth but is synthetic — ``ColName`` (the fields of
      one record) or a variant / code axis (the same record, processed
      again): every record has every level: **True**;
    * anything else without a depth (a key with no place, a key derived from a
      depthless factor, no tick layer at all): **None** — cannot be told, and the
      caller draws points.
    """
    depths = table.factor_depths
    deepest = max(keys, key=lambda name: depths.get(name, -1)) if keys else None
    what = " x ".join(keys)
    within = f" within each {' · '.join(brackets)}" if brackets else ""
    if span is None:
        return None, "No x layer to join across."
    if any(name not in depths for name in keys):
        return None, (
            f"{what} has no place in the schema hierarchy, so whether it recurs "
            f"across {span} cannot be told."
        )
    if span not in depths:
        factor = table.factor(span) if table.has_factor(span) else None
        if factor is not None and (factor.is_field or factor.is_variant):
            return True, (
                f"Every record has every {span}, so each {what} has a value at "
                f"every {span}{within}."
            )
        return None, (
            f"{span} has no place in the schema hierarchy, so whether a {deepest} "
            f"recurs across it cannot be told."
        )
    if depths[deepest] < depths[span]:
        return True, f"Each {what} has a value at every {span}{within}."
    return False, f"A {deepest} belongs to one {span}, so nothing joins it across {span}."


@takes_compiled
def spaghetti_sample_repeats(
    spec: PlotSpec, roles: dict[str, Role], table: LongTable, sample: list[str]
) -> tuple[bool, str]:
    """Whether a spaghetti's SAMPLE recurs across its innermost x tick — so
    each sample level can be its own joined line — and why, in words.

    A spaghetti line joins one identity across the innermost tick layer,
    inside one bracket of the layers above it (:func:`line_recurrence`, the
    one rule "Show sample" reads too). A subject has a value at every
    session, so "subject 01" is a real line; a trial belongs to one session,
    so "trial 1" at pre and "trial 1" at post are different trials and a
    line through them would be invented.

    When the answer is no, the sample cannot be drawn as lines and the kind
    averages it into its line instead (``CollapseSteps.final``) — the one
    exception to schema-level parity, logged where it is taken.
    """
    if not sample:
        return False, "Nothing is collapsed."
    ticks = list(reversed(spec.ordered_groups(roles, table.factor_depths)[1:]))
    span = ticks[-1] if ticks else None
    recurs, reason = line_recurrence(table, sample, span, ticks[:-1])
    if recurs:
        return True, f"{reason} One line each."
    if span is None:
        return False, "No x layer to join across — each line is the sample's mean."
    return False, (
        f"{reason} No line can join it across the axis — each line is the mean "
        f"of its {' x '.join(sample)}."
    )


@dataclass(frozen=True)
class CollapseSteps:
    """The collapse chain as a figure runs it — the same for every kind.

    ``pre`` are averaged away first, deepest first, each one grouping on every
    other factor still present — the nested, unweighted means. What remains has
    one row per level of the sample key(s): **the sample, which every kind
    draws** (schema-level parity, 2026-09-19), each in its own geometry:

    * a summary kind (bar, band) computes centre ± spread over the sample rows
      in its own panel step (``reduce._summarize``);
    * a distribution kind (box, violin) draws the sample rows as they are;
    * scatter and strip draw one point per sample row;
    * line and spaghetti draw one polyline per sample level
      (:data:`UNIT_KINDS`, ``GroupingLayers.units``).

    There is no step after the sample — with ONE exception. The old
    ``final`` (the sample's own mean, for scatter / strip / line /
    spaghetti) now runs only for a **spaghetti whose sample does not recur
    across its x ticks** (:func:`spaghetti_sample_repeats`: trials under a
    session tick cannot be joined, so each line is their mean). Everywhere
    else a bar of subjects and a scatter of subjects are drawn from the same
    rows — and the "Save data" CSV (``export.plot_data``) is those rows.

    ``pooled`` (``Aggregation.pooled``) empties ``pre``: every collapsed key
    is the sample at once, one groupby, weighted by N.

    One owner, read by ``reduce``, ``reducer`` and ``ylimits`` — a chain
    computed two ways is a preview that disagrees with its own axis.
    """

    pre: list[str]
    sample: list[str]
    #: The sample averaged too — ONLY for a spaghetti whose sample cannot be
    #: joined across its ticks (see above). Empty for every other figure.
    final: list[str] = field(default_factory=list)

    @property
    def all(self) -> list[str]:
        return [*self.pre, *self.sample]

    @property
    def sample_key(self) -> str | None:
        """The one sample key, or None when pooled (several) or absent."""
        return self.sample[0] if len(self.sample) == 1 else None


@takes_compiled
def collapse_steps(
    spec: PlotSpec, roles: dict[str, Role], table: LongTable
) -> CollapseSteps:
    """:class:`CollapseSteps` — see :func:`collapse_order`. The same for every
    kind (every kind draws the same sample), except the spaghetti case
    documented on the class."""
    order = collapse_order(roles, table)
    if not order:
        return CollapseSteps(pre=[], sample=[])
    # A text measure: "Collapse" means POOL (user, 2026-11-01), and what the
    # pooled rows are depends on the mode (`categorical`). A count has no
    # sample — every collapsed key is summed into the bar. Category
    # positions are drawn record by record — every collapsed key is the
    # (pooled) sample, nothing reduced. A proportion keeps the ordinary
    # split: everything beneath the sample key pools into one % per unit
    # (`reduce._collapse_levels` pools it), and the units are the sample.
    mode = categorical_mode(spec, table)
    if mode is CategoricalStat.COUNT:
        return CollapseSteps(pre=list(order), sample=[])
    if mode is CategoricalStat.VALUE:
        return CollapseSteps(pre=[], sample=list(order))
    if spec.aggregate.pooled:
        pre, sample = [], list(order)
    else:
        pre, sample = list(order[:-1]), [order[-1]]
    final: list[str] = []
    if spec.kind is PlotKind.SPAGHETTI:
        repeats, reason = spaghetti_sample_repeats(spec, roles, table, sample)
        if not repeats:
            final = list(sample)
        Log.debug("spaghetti sample %s: %s", sample, reason, layer=LAYER)
    return CollapseSteps(pre=pre, sample=sample, final=final)


def has_sample(roles: dict[str, Role]) -> bool:
    """Whether any factor is collapsed — i.e. whether there is a sample for a
    distribution kind to summarise. Cheaper than :func:`sample_key` and needs
    no table, for the capability report's per-kind loop."""
    return any(role is Role.COLLAPSE for role in roles.values())



# ---------------------------------------------------------------------------
# "Show sample": the collapse chain, cut early, drawn on top of the marks
# ---------------------------------------------------------------------------


@takes_compiled
def overlay_unavailable(
    spec: PlotSpec,
    roles: dict[str, Role],
    shape: Shape,
    categorical: CategoricalStat | None = None,
) -> str | None:
    """Why this figure cannot carry a "Show sample" overlay, or None.

    The one statement of what an overlay needs — the kind draws summative
    marks on a categorical x (:data:`OVERLAY_KINDS`, no ``x_measure``), the
    drawn shape is scalar, and something is collapsed so there is a sample
    to show. Shared by ``validate`` (which ignores the names, with this
    reason logged) and the capability report (which greys the section out
    with it), so the two can never disagree.
    """
    # A text measure (`categorical`, the mode `categorical_mode` gives —
    # passed in, since this function sees no table). Only a proportion has
    # per-unit values to show; a count IS the pooled records.
    if categorical is CategoricalStat.COUNT:
        return (
            "A count has no sample: every collapsed record is in the bar. Draw "
            "a proportion to show one point per unit."
        )
    if categorical is CategoricalStat.VALUE:
        return "Every record is already drawn as its own point."
    if stacks(spec):
        return (
            "Stacked bars pile the colour levels on one tick, so a point could "
            "not sit beside its own bar. Unstack the bars to show the sample."
        )
    if spec.kind not in OVERLAY_KINDS and spec.kind not in UNIVARIATE_KINDS:
        return (
            f"A {spec.kind} plot has no mark to place sample points beside; the "
            f"overlay is for bar, box, violin, point, strip, spaghetti, "
            f"histogram and density curve."
        )
    # (An x–y layer is a scatter / connected / regression: none is an
    # overlay kind, so the kind check above already answers it.)
    if shape is not Shape.SCALAR:
        return f"The drawn shape is {shape}; the overlay needs one value per row."
    if not has_sample(roles):
        return "Nothing is collapsed, so there is no sample to show."
    return None


@dataclass(frozen=True)
class OverlaySteps:
    """The overlay chain: which collapsed keys average away, which remain.

    ``averaged`` is the collapse chain up to (not including) the deepest key
    the user checked — deepest first, run exactly as the marks' own chain is
    (``reduce._collapse_levels``). ``shown`` is the rest, **outermost first**:
    the identity of one overlay point, and the columns its hover names.
    """

    averaged: list[str]
    shown: list[str]

    @property
    def deepest_shown(self) -> str:
        return self.shown[-1]


def chain_cut(order: list[str], key: str) -> tuple[list[str], list[str]]:
    """``(averaged, kept)``: the collapse chain ``order`` (deepest first) cut
    just before ``key`` — every key deeper than it averages away, ``key``
    and everything shallower stays.

    One rule shared by "Show sample" (:func:`overlay_steps`) and the "Save
    data" depth (``export.plot_data``): checking ``trial`` in either means
    "cycles averaged within each trial, every trial of every subject kept".
    A deeper key implies the shallower ones, because they are its identity.
    """
    cut = order.index(key)
    return list(order[:cut]), list(order[cut:])


@takes_compiled
def overlay_steps(
    spec: PlotSpec, roles: dict[str, Role], table: LongTable
) -> OverlaySteps | None:
    """The overlay chain for ``spec.show_sample``, or None when there is none.

    The rule is a cut: with the chain ``[cycle, trial, subject]`` (deepest
    first), checking ``trial`` averages ``cycle`` and shows ``trial`` and
    ``subject`` — a trial is a trial *of* a subject, so a deeper key implies
    every shallower collapsed key. Checked names that are not collapsed right
    now (the user moved the factor to a grouping, say) are ignored and logged;
    ``validate`` refuses names that are not factors at all.
    """
    if not spec.show_sample:
        return None
    order = collapse_order(roles, table)
    checked = [name for name in spec.show_sample if name in order]
    ignored = [name for name in spec.show_sample if name not in order]
    if ignored:
        Log.debug(
            "show_sample: %s not collapsed right now, ignored", ignored, layer=LAYER
        )
    if not checked:
        return None
    averaged, kept = chain_cut(order, min(checked, key=order.index))
    steps = OverlaySteps(averaged=averaged, shown=list(reversed(kept)))
    Log.debug(
        "show_sample %s: average %s, one point per %s",
        spec.show_sample,
        steps.averaged or "nothing",
        " x ".join(steps.shown),
        layer=LAYER,
    )
    return steps


@takes_compiled
def overlay_is_rug(spec: PlotSpec) -> bool:
    """Whether "Show sample" draws a RUG rather than points (user, 2026-11-01):
    on a univariate kind (histogram, KDE) the sample values go along x, one
    tick each, shaded by crowding (`bins.RUG_SOURCE`). The ONE statement of
    the overlay's form: reduce, the renderers, codegen and the capability
    report read it. Joining and the overlay's own colour do not apply."""
    return spec.kind in UNIVARIATE_KINDS


@takes_compiled
def overlay_color(spec: PlotSpec, steps: OverlaySteps | None) -> str | None:
    """The shown key colouring the overlay (``PlotSpec.sample_color``), or
    None when the points take their mark's colour.

    The ONE statement of when the setting is active: the key must be one of
    the overlay's shown keys right now. A setting that names a key not shown
    (unticked, or no longer collapsed) is inert — kept in the spec, listed by
    the capability report — the same contract as ``show_sample`` entries,
    so the dropdown's state is never something the spec must adjudicate.
    ``reduce``, ``codegen`` and ``capability`` all read this, never the
    field.
    """
    if spec.sample_color is None or steps is None:
        return None
    if overlay_is_rug(spec):
        # A rug is shaded by crowding in the mark's colour (`bins.RUG_SOURCE`):
        # no colour of its own.
        return None
    if spec.sample_color not in steps.shown:
        Log.debug(
            "sample_color %r not shown right now (shown: %s), inert",
            spec.sample_color,
            steps.shown,
            layer=LAYER,
        )
        return None
    return spec.sample_color


@dataclass(frozen=True)
class OverlayJoin:
    """Whether overlay points are joined into lines, and why."""

    join: bool
    #: True when the rule decided (``PlotSpec.join_sample`` is None).
    automatic: bool
    reason: str


@takes_compiled
def overlay_in_legend(spec: PlotSpec, color: str | None) -> bool:
    """Whether the overlay's own colour levels are listed in the legend.

    ``color`` is the ACTIVE overlay colour (:func:`overlay_color`, or
    ``ResolvedPlot.sample_color``). Painted in its mark's colour the overlay
    adds nothing a legend could say, so there is nothing to list; with its
    own colour it is listed unless ``PlotSpec.sample_in_legend`` is off, and
    then the legend reads exactly as though no key were shown (user,
    2026-09-23: a 14-subject block took half of spec/images/graph2.png).
    The ONE statement of that rule: ``render.base.sample_legend_levels``
    (both renderers) and ``codegen`` read it, never the field.
    """
    return bool(color) and spec.sample_in_legend


@takes_compiled
def overlay_join(
    spec: PlotSpec,
    roles: dict[str, Role],
    table: LongTable,
    steps: OverlaySteps | None = None,
) -> OverlayJoin:
    """Join the overlay points across x, or leave them as points.

    A joined line spans the **innermost tick layer** only
    (``GroupingLayers.span``); the outer layers (``brackets``) and, on a
    spaghetti, the line a point sits on are part of the run identity
    (``resolved.SAMPLE_RUN``) and never crossed. The automatic rule is
    :func:`line_recurrence`: the deepest shown key recurs across the span —
    a subject has a value at every session, every record has every
    ``ColName`` — so the points are repeated measures and are joined; a
    trial belongs to one session, so nothing is joined; a span or key with
    no place in the hierarchy cannot be told and the rule declines with the
    reason. ``PlotSpec.join_sample`` overrides the rule either way.
    """
    if steps is None:
        steps = overlay_steps(spec, roles, table)
    if steps is None:
        return OverlayJoin(join=False, automatic=True, reason="No overlay.")
    if overlay_is_rug(spec):
        return OverlayJoin(
            join=False, automatic=True, reason="A rug's ticks are never joined."
        )
    if spec.join_sample is not None:
        return OverlayJoin(
            join=spec.join_sample,
            automatic=False,
            reason="Set by hand." if spec.join_sample else "Points only, set by hand.",
        )

    layers = grouping_layers(spec, table, roles)
    recurs, reason = line_recurrence(
        table, [steps.deepest_shown], layers.span, layers.brackets
    )
    Log.debug(
        "overlay join: shown=%s span=%r brackets=%s depths=%s -> %s (%s)",
        steps.shown,
        layers.span,
        layers.brackets,
        {name: table.factor_depths.get(name) for name in [*steps.shown, *layers.ticks]},
        recurs,
        reason,
        layer=LAYER,
    )
    if recurs is None:
        return OverlayJoin(join=False, automatic=True, reason=reason)
    if recurs:
        return OverlayJoin(join=True, automatic=True, reason=f"Repeated measures: {reason}")
    return OverlayJoin(join=False, automatic=True, reason=f"Not repeated measures: {reason}")


def overlay_granularity(
    steps: OverlaySteps, join: OverlayJoin, layers: GroupingLayers | None = None
) -> str:
    """The sentence the panel shows under the checkboxes: what one point is,
    what was averaged to get it, and whether — and across what — the points
    are joined (the span, inside each bracket)."""
    what = f"One point per {' · '.join(steps.shown)}"
    if steps.averaged:
        text = f"{what}; {', '.join(steps.averaged)} averaged within it."
    else:
        text = f"{what} — the raw data."
    if not join.join:
        lines = "Points only."
    elif layers is not None and layers.span:
        within = f" within each {' · '.join(layers.brackets)}" if layers.brackets else ""
        lines = f"Lines join the points across {layers.span}{within}."
    else:
        lines = "Lines join the points."
    return f"{text} {lines} {join.reason}"


# ---------------------------------------------------------------------------
# How the grouping list reads for a kind
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GroupingLayers:
    """One reading of the grouping list for one kind.

    ``ticks`` is in **drawing order — outermost first** — because that is
    what ``xaxis.plan_x_axis``, the bracket arithmetic and the composed leaf
    key were written against; ``series`` keeps the spec's innermost-first
    order. Nobody reverses either list ad hoc; this is the one place the
    innermost-first spec meets the outermost-first axis.

    **Colour is paint** (user decision, 2026-09-21). The coloured layer is a
    tick like any other: it keeps the position the grouping list gave it,
    composes into the leaf key, and is labelled below the axis. Colouring it
    additionally paints each mark by its level (``COLOR`` in the panel
    frame) and lists the levels in the legend — nothing moves, nothing is
    re-partitioned. Until 2026-09-21 the coloured layer was pulled out of the
    ticks and dodged innermost, so tagging the middle of a three-layer
    nesting rearranged every bar; that is the behaviour this replaces.

    ``units`` are the SAMPLE keys a line / spaghetti draws one polyline each
    for (:data:`UNIT_KINDS`), innermost first like ``series``. They are part
    of the series id (:attr:`identity`) and nothing else: never a dash style,
    never a legend entry — thirty subjects' lines share their group's colour
    and dash, exactly as seaborn's ``units=`` draws them.
    """

    ticks: list[str]
    series: list[str]
    color: str | None
    units: list[str] = field(default_factory=list)

    @property
    def identity(self) -> list[str]:
        """Every layer of one polyline's id, innermost first: the units inside
        the grouping's series layers (``"groupA | 01"`` once composed
        outermost-first)."""
        return [*self.units, *self.series]

    @property
    def span(self) -> str | None:
        """The layer a joined line runs along — the INNERMOST tick, whose
        levels are labelled under the marks — or None with no tick at all.
        A "Show sample" line and a spaghetti's polyline both span exactly
        this layer (:func:`line_recurrence`)."""
        return self.ticks[-1] if self.ticks else None

    @property
    def brackets(self) -> list[str]:
        """The tick layers ABOVE the span, outermost first — the brackets
        drawn over the axis. A line never crosses one: their values are part
        of the run's identity (``resolved.SAMPLE_RUN``)."""
        return list(self.ticks[:-1])

    @property
    def labelled_ticks(self) -> list[str]:
        """The tick layers labelled below the axis — ``ticks`` itself; kept
        as a name because that is what ``MAX_X_LAYERS`` is a cap on."""
        return list(self.ticks)


@takes_compiled
def grouping_layers(
    spec: PlotSpec,
    table: LongTable,
    roles: dict[str, Role] | None = None,
    kind: PlotKind | None = None,
    shape: Shape | None = None,
) -> GroupingLayers:
    """
    How ``spec.groups`` reads for ``kind`` on this table's measure.

    * categorical x (a scalar measure, no ``x_measure``): every layer is a
      nested tick, first entry innermost;
    * **spaghetti**: the first entry is the lines — one polyline per level,
      joining its points across the layer just above it — and the rest are
      ticks;
    * ``x_measure`` set, or a 1-D measure (x is the sample index): every
      layer is a series, one line / band / point set per leaf group;
    * 2-D: nothing may group (``validate`` says so); both lists empty.

    ``table`` must be the table the figure is drawn from — after the cell
    collapse — so a 1-D measure drawn as a violin reads as the scalar it has
    become; a caller holding the raw table passes the effective ``shape``
    instead (``codegen`` does).
    """
    assignment = complete_assignment(spec, table)
    roles = roles if roles is not None else assignment.roles
    groups = spec.ordered_groups(roles, table.factor_depths)
    color = spec.color if paints(spec.color, roles) else (
        assignment.color if paints(assignment.color, roles) else None
    )
    kind = kind or spec.kind
    if shape is None:
        shape = table.shape_of(spec.y_measure) if spec.measures else Shape.UNKNOWN

    if shape is Shape.MATRIX_2D:
        return GroupingLayers(ticks=[], series=[], color=color)
    if kind is PlotKind.HEATMAP:
        # The grid heatmap: its two layers are the grid's axes (`grid_layers`),
        # not ticks — nothing nests, nothing is painted by a level.
        return GroupingLayers(ticks=[], series=[], color=None)
    # One polyline per sample level for the kinds that draw lines — see
    # UNIT_KINDS. Read off the one collapse chain, so a pooled spec draws one
    # line per (trial, subject) row, which is what its sample is.
    units: list[str] = []
    if kind in UNIT_KINDS:
        sample = collapse_steps(spec, roles, table).sample
        # A spaghetti joins its lines across the ticks: only a sample that
        # recurs there can be a line (see spaghetti_sample_repeats).
        if kind is not PlotKind.SPAGHETTI or spaghetti_sample_repeats(
            spec, roles, table, sample
        )[0]:
            units = [name for name in sample if name not in groups]
    if kind in UNIVARIATE_KINDS:
        # One histogram (curve) per level of the ONE grouping layer a
        # univariate kind may have (`kind_requirement`), always painted:
        # overlaid bars or curves in one colour could not be told apart, so
        # the layer is its colour.
        if color is None and len(groups) == 1:
            color = groups[0]
        return GroupingLayers(ticks=[], series=list(groups), color=color, units=units)
    if spec.x_measure is not None or shape is Shape.SERIES_1D or kind in CONTINUOUS_X_KINDS:
        return GroupingLayers(ticks=[], series=list(groups), color=color, units=units)
    # Every grouping layer is a tick, the coloured one included: colour
    # paints, it never moves a mark (see GroupingLayers).
    if kind is PlotKind.SPAGHETTI:
        lines, rest = groups[:1], groups[1:]
        return GroupingLayers(
            ticks=list(reversed(rest)), series=list(lines), color=color, units=units
        )
    if color is not None and stacks(spec, kind):
        # Stacked bars (`stacking`): the coloured layer's levels share their
        # parent's tick and pile up on it, so it is the one layer that is NOT
        # a tick. Everything else about colour is unchanged.
        ticks = [name for name in reversed(groups) if name != color]
        return GroupingLayers(ticks=ticks, series=[], color=color, units=units)
    return GroupingLayers(ticks=list(reversed(groups)), series=[], color=color, units=units)


@takes_compiled
def grid_layers(
    spec: PlotSpec, table: LongTable, roles: dict[str, Role] | None = None
) -> tuple[str | None, str | None]:
    """``(columns, rows)`` of a grid heatmap — the OUTER grouping layer along
    x, the inner one down y — or ``(None, None)`` without exactly two layers
    (``kind_requirement`` says why). The one reading, shared by the panel
    frame (``reduce._grid_frame``) and codegen."""
    assignment = complete_assignment(spec, table)
    groups = spec.ordered_groups(roles or assignment.roles, table.factor_depths)
    if len(groups) != 2:
        return None, None
    inner, outer = groups
    return outer, inner


@takes_compiled
def tick_layers(
    spec: PlotSpec, table: LongTable, roles: dict[str, Role] | None = None
) -> list[str]:
    """The nested x layers, outermost first (:class:`GroupingLayers`)."""
    return grouping_layers(spec, table, roles).ticks


@takes_compiled
def series_layers(
    spec: PlotSpec, table: LongTable, roles: dict[str, Role] | None = None
) -> list[str]:
    """The series-identity layers, innermost first (:class:`GroupingLayers`)."""
    return grouping_layers(spec, table, roles).series


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


@takes_compiled
def layer_cap_reason(
    spec: PlotSpec,
    table: LongTable,
    roles: dict[str, Role] | None = None,
    kind: "PlotKind | None" = None,
    shape: Shape | None = None,
) -> str | None:
    """Why the grouping has too many labelled tick layers for ``kind``, or None.

    The one statement of the ``MAX_X_LAYERS`` cap, shared by ``validate``
    (which refuses the spec) and ``capability.capabilities`` (which greys the
    kind out with this text). It is per KIND because the cap is on labelled
    TICKS, and a kind decides whether the grouping list is ticks or series:
    four grouping layers are four series on a 1-D line and four nested ticks
    on the box that cell-collapses the same measure. Until 2026-09-19 only
    ``validate`` applied it, so the panel offered a bar that then failed to
    draw (found by the role-assignment sweep, plan B1).
    """
    layers = grouping_layers(spec, table, roles, kind, shape=shape)
    if len(layers.labelled_ticks) > MAX_X_LAYERS:
        return (
            f"At most {MAX_X_LAYERS} labelled tick layers fit on the x axis; "
            f"got {len(layers.labelled_ticks)}: {layers.labelled_ticks}. A "
            f"fourth level of nesting cannot be read off an axis -- move one "
            f"to 'facet' (separate panels) or 'iterate' (separate figures)."
        )
    return None


def kind_requirement(
    kind: PlotKind, shape: Shape, roles: dict[str, Role], n_groups: int
) -> str | None:
    """Why ``kind`` cannot be drawn with these roles, or None when it can.

    The one statement of what each kind needs from the assignment, shared by
    ``validate`` (which refuses the spec) and ``capability.why_unavailable``
    (which greys the option out with this text) — so the kind list and the
    renderer can never disagree about a kind.
    """
    if kind in SAMPLE_NEEDING_KINDS and not has_sample(roles):
        what = {
            PlotKind.BAND: "an error band",
            PlotKind.HISTOGRAM: "a histogram",
            PlotKind.KDE: "a density curve",
        }.get(kind, "a distribution")
        return (
            f"Needs a sample: set at least one factor to 'collapse' — its "
            f"levels (after any inner collapse) are what {what} is drawn over."
        )
    if kind in UNIVARIATE_KINDS and n_groups > 1:
        what = "histogram" if kind is PlotKind.HISTOGRAM else "density curve"
        return (
            f"A {what} plot draws one {what} per level of ONE grouping layer "
            "(its colour); move the other layers to 'Separate panels' or "
            "'Separate figures'."
        )
    if kind is PlotKind.HEATMAP and shape is not Shape.MATRIX_2D and n_groups != 2:
        # The grid heatmap (`reduce._grid_frame`): one cell per pair of the
        # two layers — columns the outer, rows the inner — coloured by the
        # mark's value.
        return (
            "A heatmap of one value per cell needs exactly two grouping "
            "layers: the outer one runs along x, the inner one down y."
        )
    if kind is PlotKind.SPAGHETTI and n_groups < 2:
        return (
            "Needs two grouping layers: the first is the lines (one per "
            "subject, say) and the second is the x positions they join across."
        )
    return None


def paints(colour: "str | None", roles: "dict[str, Role]") -> bool:
    """Whether ``colour`` can paint the marks: every record of a mark shares
    one level of it. True for a key the marks are split by, on the axes
    (GROUP), between panels (FACET) or between figures (ITERATE); False for
    a key they are averaged over. Colour never splits anything itself."""
    return colour is not None and roles.get(colour) in (Role.GROUP, Role.FACET, Role.ITERATE)


def colour_unpainted(colour: str, roles: "dict[str, Role]") -> str:
    """Why a colour key the marks are not split by paints nothing, in the
    rail's words. The one statement of it: ``validate`` logs it and the
    capability report sends it."""
    role = roles.get(colour)
    if role is Role.COLLAPSE:
        return (
            f"each mark is averaged over {colour}, so it has no single {colour} to be "
            f"coloured by. Tick {colour} in the layer's \"One … per\" to colour by it."
        )
    return f"{colour} is not a key of this plot's marks."


@takes_compiled
def custom_kind_problem(spec: PlotSpec) -> str | None:
    """Why ``spec.kind`` and ``spec.custom`` disagree, or None.

    The one statement of the pairing: a CUSTOM kind is drawn by the function
    ``spec.custom`` names, and a built-in kind has no function. A built-in
    kind carrying a function would be ambiguous about which one draws, so it
    is refused rather than one of them silently winning.
    """
    if spec.kind is PlotKind.CUSTOM:
        if spec.custom is None or not spec.custom.function:
            return (
                "Kind 'custom' needs the plot_ function that draws it "
                "(PlotSpec.custom.function). Open the plot from its plot_ node."
            )
        return None
    if spec.custom is not None:
        return (
            f"Kind {spec.kind} is drawn by scistackplot, but the spec also names "
            f"the function {spec.custom.function!r}. Set kind='custom' to draw "
            f"with the function, or remove PlotSpec.custom."
        )
    return None


#: Why an x–y type (scatter, connected scatter, regression) has nothing to
#: draw yet: its x slot names no variable.
XY_NEEDS_X = "Plots one variable against another: choose a variable for x."


#: Why a log axis is ignored on a histogram, a KDE or a regression (user,
#: 2026-10-22): a fit of the raw values drawn on a log axis is not a straight
#: line, a histogram's bins are equal widths of the raw values, and a KDE's
#: kernel is in raw units.
CONTINUOUS_LOG_REASON = (
    "Log axes are ignored on a histogram, a density curve or a regression: "
    "the bins, the curve and the fit are on the raw values."
)


@takes_compiled
def continuous_log_inert(spec: PlotSpec) -> bool:
    """Whether this spec asks for a log axis its kind ignores. One rule for
    ``reduce`` (which drops it with :data:`CONTINUOUS_LOG_REASON`) and
    ``codegen`` (which then emits no log scale)."""
    return spec.kind in CONTINUOUS_X_KINDS and (spec.style.log_x or spec.style.log_y)


@takes_compiled
def continuous_kind_problem(spec: PlotSpec, table: LongTable) -> str | None:
    """Why a histogram, a density curve or an x–y type cannot be drawn as
    specified, or None: an x–y type's x (``XY_NEEDS_X``), a histogram's bin
    settings (``bins.histogram_problem``), a density curve's. Shared by
    ``validate`` and the capability report. (A histogram never has an x: its
    one slot is ``value``, ``slots.slots_of``.)
    """
    from .slots import XY_KINDS

    if spec.kind in XY_KINDS and spec.x_measure is None:
        return XY_NEEDS_X
    if spec.kind is PlotKind.HISTOGRAM:
        from ..reduce.bins import histogram_problem

        temporal = spec.y_measure in table.measure_names and table.measure(spec.y_measure).temporal
        problem = histogram_problem(spec.histogram, temporal=temporal)
        if problem is not None:
            return f"Histogram bins: {problem}"
    if spec.kind is PlotKind.KDE:
        from ..reduce.kde import kde_problem

        problem = kde_problem(spec.kde.bandwidth_adjust, spec.kde.cut)
        if problem is not None:
            return f"Density curve: {problem}"
    return None


def unknown_role_names(spec: PlotSpec, table: LongTable) -> list[str]:
    """The spec's role names that name no factor of ``table`` (the derived
    table a figure is drawn from), the ONE statement of the rule: dropped at
    every resolve (:func:`drop_unknown_roles`) and reported when a saved plot
    is reopened (``restore.reconcile``).

    Ordinary ways in: a ``Code:<fn>`` role from before a slot chose one
    variant (one variant is no longer a factor); a ``Layer`` role after the
    plot dropped to one layer; a spec saved against a deeper variable.
    Refusing them was an unfixable state in the panel (the factor is not
    listed, so its role cannot be removed). Not a factor the text-measure
    rewrite makes later (``categorical``'s ``Level``): it is in no table YET.
    """
    from ..reduce.categorical import synthetic_factor_names

    pending = synthetic_factor_names(spec, table)
    return [name for name in spec.roles if not table.has_factor(name) and name not in pending]


@takes_compiled
def drop_unknown_roles(spec: PlotSpec, table: LongTable) -> PlotSpec:
    """``spec`` without roles naming no factor of ``table``
    (:func:`unknown_role_names`), WARNed; the grouping order and the colour go
    with the role, or a stale ``color`` would fail ``validate``."""
    stale = unknown_role_names(spec, table)
    if not stale:
        return spec
    Log.warn(
        "role(s) for %s ignored -- not factors of this table (%s)",
        stale,
        table.factor_names,
        layer=LAYER,
    )
    return replace(
        spec,
        roles={k: v for k, v in spec.roles.items() if k not in stale},
        groups=[g for g in spec.groups if g not in stale],
        color=None if spec.color in stale else spec.color,
    )


@takes_compiled
def validate(spec: PlotSpec, table: LongTable) -> None:
    """Raise :class:`RoleError` if the spec cannot be resolved against the table."""
    # --- measures exist -------------------------------------------------
    if not spec.measures:
        raise RoleError("This plot has no layers yet. Add one with +.")
    for measure in [*spec.measures, spec.x_measure]:
        if measure is not None and measure not in table.measure_names:
            from .compiled import X_MEASURE, Y_MEASURE

            if measure in (Y_MEASURE, X_MEASURE):
                # The stack's column: say which variables, and the loader's
                # reasons (`LongTable.layer_notes`), never "y".
                why = "; ".join(n for notes in table.layer_notes.values() for n in notes)
                raise RoleError(
                    f"{spec.value_text if measure == Y_MEASURE else measure} could not be "
                    f"loaded from this data: "
                    + (why or f"available measures are {table.measure_names}.")
                )
            raise RoleError(
                f"Measure {measure!r} is not in the table. "
                f"Available measures: {table.measure_names}"
            )

    # --- a custom kind names its function -------------------------------
    problem = custom_kind_problem(spec)
    if problem is not None:
        raise RoleError(problem)

    # --- mark weights are positive multipliers ---------------------------
    # Every layer's own (a layer setting since 2026-12-09), named by layer.
    for layer in spec.layers:
        for name in ("sample_weight", "line_weight"):
            problem = weight_problem(getattr(layer, name))
            if problem is not None:
                raise RoleError(f"Layer {layer.name!r}: {name} {problem}.")
    problem = y_titles_problem(spec.style.y_titles)
    if problem is not None:
        raise RoleError(f"style.y_titles {problem}.")
    problem = legend_place_problem(spec.style.legend)
    if problem:
        raise RoleError(f"style.legend {problem}.")

    # --- datetimes (scistackplot.reduce.temporal) ------------------------------
    try:
        normalize_mode(spec.time_zone)
    except ValueError as exc:
        raise RoleError(f"time_zone: {exc}") from exc
    if table.measure(spec.y_measure).temporal:
        # A log axis is inert, not refused (reduce turns it off with a note).
        if spec.kind in BAR_KINDS:
            raise RoleError(f"{spec.value_text!r} is a datetime. {BAR_REASON}")
    # A datetime x measure is drawn on a time axis (temporal.apply_temporal
    # converts it with the y measure; reduce._attach_temporal places it).

    # --- the continuous-x kinds (histogram, regression) ------------------
    problem = continuous_kind_problem(spec, table)
    if problem is not None:
        raise RoleError(problem)

    # --- a text measure (scistackplot.reduce.categorical) -----------------------
    problem = categorical_problem(spec, table)
    if problem is not None:
        raise RoleError(problem)

    # --- roles name real factors ----------------------------------------
    unknown =[name for name in spec.roles if not table.has_factor(name)]
    if unknown:
        raise RoleError(
            f"Roles assigned to unknown factor(s) {unknown}. "
            f"Table factors: {table.factor_names}"
        )


    shape = table.shape_of(spec.y_measure)
    assignment = complete_assignment(spec, table)
    roles = assignment.roles

    # --- colour names a grouping layer -----------------------------------
    if spec.color is not None and not paints(spec.color, roles):
        # Colour is paint (user decision 2026-12-12): it never splits the
        # marks, so a colour key the marks are not split by paints nothing
        # rather than refusing the figure. `colour_unpainted` says why.
        Log.info(
            "[colour] %s paints nothing: %s",
            spec.color, colour_unpainted(spec.color, roles), layer=LAYER,
        )

    # --- grouping per shape ----------------------------------------------
    if shape is Shape.MATRIX_2D and assignment.groups:
        raise RoleError(
            f"Measure {spec.value_text!r} is 2-D (heatmap); its axes come from "
            f"the matrix itself, so {assignment.groups} cannot group it. Use "
            f"'facet' (separate panels) or 'iterate' (separate figures)."
        )
    cap = layer_cap_reason(spec, table, roles)
    if cap is not None:
        raise RoleError(cap)

    # --- the kind's own needs --------------------------------------------
    requirement = kind_requirement(spec.kind, shape, roles, len(assignment.groups))
    if requirement is not None:
        from . import levels as layer_levels

        # A summary with nothing to average under a plot level: say it in
        # the rail's words (model.levels), not in roles.
        said = layer_levels.nothing_to_average(spec, roles)
        raise RoleError(said or f"Kind {spec.kind} cannot be drawn: {requirement}")

    # --- "Show sample" names real factors --------------------------------
    #
    # A name that is a factor but not collapsed right now is INERT (ignored
    # by `overlay_steps`, reported by capability), the same way
    # `cell_statistic` is inert on a line — the checkbox state must never be
    # a state the spec has to adjudicate. A name that is no factor at all is
    # a typo or a stale spec, and that IS refused.
    unknown_shown = [name for name in spec.show_sample if not table.has_factor(name)]
    if unknown_shown:
        raise RoleError(
            f"show_sample names unknown factor(s) {unknown_shown}. "
            f"Table factors: {table.factor_names}"
        )
    if spec.show_sample:
        from ..reduce.cell import effective_shape  # the shape the FIGURE draws

        reason = overlay_unavailable(
            spec, roles, effective_shape(spec, table), categorical_mode(spec, table)
        )
        if reason is not None:
            Log.debug("show_sample %s inert: %s", spec.show_sample, reason, layer=LAYER)
    # Same split for the overlay's own colour: a typo is refused, a key that
    # is a factor but not shown right now is inert (`overlay_color`).
    if spec.sample_color is not None and not table.has_factor(spec.sample_color):
        raise RoleError(
            f"sample_color names unknown factor {spec.sample_color!r}. "
            f"Table factors: {table.factor_names}"
        )

    # --- compare to reference -------------------------------------------
    #
    # Never refused: a comparison that cannot apply (its layer left the
    # grouping, a log axis, an x-y plot) is INERT and the figure draws the raw
    # values, the same policy as show_sample. `compare.unavailable` is the one
    # statement of why; the capability report shows it.
    if spec.comparison is not None and spec.comparison.active:
        from ..reduce.compare import unavailable as comparison_unavailable

        reason = comparison_unavailable(spec, table, roles, assignment.groups)
        if reason is not None:
            Log.info("comparison inert: %s", reason, layer=LAYER)

    # (Variants are never replicates: each slot draws ONE variant and
    # `variants.narrow_slot` drops the variant columns, so the stacked table
    # has no variant factor to collapse — the old rule here is gone.)

    # --- 1-D needs an index ---------------------------------------------
    if shape is Shape.SERIES_1D and spec.index_column:
        if (
            spec.index_column not in table.frame.columns
            and spec.index_column != table.index_column
        ):
            raise RoleError(
                f"index_column {spec.index_column!r} is neither a column of the "
                f"table nor its declared index column ({table.index_column!r})."
            )


# ---------------------------------------------------------------------------
# Kind changes
# ---------------------------------------------------------------------------


@takes_compiled
def roles_for_kind(
    spec: PlotSpec, table: LongTable, kind: "PlotKind"
) -> Assignment | None:
    """The assignment ``kind`` should open with, or None to keep the current one.

    A 1-D measure opens with every schema key on ITERATE (one record per
    figure); a scalar measure opens with its own level grouped and the rest
    iterated. Selecting a scalar kind for a 1-D measure moves it from the
    first world to the second — and with everything iterated there is no
    sample, so box and violin would stay greyed out and the first click on
    Violin would appear to do nothing.

    So the assignment is re-defaulted, but **only when it is still the
    untouched default for the shape it was built for**. A user who has
    assigned roles by hand keeps every one of them; this never overwrites a
    decision, which is why the test is equality against
    ``default_assignment`` rather than a heuristic about which roles "look
    default".

    ``table`` is the derived table BEFORE any cell collapse — this has to see
    the measure as the data holds it to know that a shape change is happening.
    """
    from ..reduce.cell import effective_shape

    if not spec.measures or spec.y_measure not in table.measure_names:
        return None
    if is_categorical_measure(table, spec.y_measure) and spec.x_measure is None:
        return categorical_roles_for(spec, table, kind)

    current = effective_shape(spec, table)
    proposed = effective_shape(replace(spec, kind=kind), table)
    measure = spec.y_measure
    if spec.figure_level is not None:
        return _level_for_kind(spec, table, kind, current, proposed)
    if current is proposed:
        # A histogram on a scalar measure's untouched opening state: one mark
        # per trial, nothing collapsed — so nothing to count. Picking it
        # collapses the grouped level, in the same click.
        if (
            kind in UNIVARIATE_KINDS
            and Assignment(spec.roles, spec.groups, spec.color)
            == default_assignment(table, measure, shape=current)
            and not has_sample(spec.roles)
        ):
            return with_requirements_for(
                default_assignment(table, measure, shape=current), table, kind
            )
        return None

    if Assignment(spec.roles, spec.groups, spec.color) != default_assignment(
        table, measure, shape=current
    ):
        return None
    return with_requirements_for(
        default_assignment(table, measure, shape=proposed), table, kind
    )


def _level_for_kind(
    spec: PlotSpec, table: LongTable, kind: "PlotKind", current: Shape, proposed: Shape
) -> Assignment | None:
    """:func:`roles_for_kind` under a plot level: the same "only while still
    the untouched default" rule, but what moves is the LEVEL.

    Untouched = no role set by hand (keys moved on the shelves are explicit
    roles) and the level is the default for the figure's current shape and
    kind. Then the level becomes the default for the new kind: a fresh 1-D
    plot (one figure per trial) picking Violin opens one figure per subject,
    sessions on x, trials averaged into each violin.
    """
    if spec.roles:
        return None
    if getattr(spec, "figure_by", None) is not None:
        # The figures were chosen key by key (`PlotSpec.figure_by`): never
        # the untouched default, whatever level the set lowers to.
        return None
    measure = spec.y_measure
    was = default_figure_level(table, measure, shape=current, kind=spec.kind)
    if spec.figure_level != was:
        return None
    target = default_figure_level(table, measure, shape=proposed, kind=kind)
    if target is None or target == spec.figure_level:
        return None
    Log.debug(
        "[figure_level] %s -> %s: untouched default level %s moves to %s",
        spec.kind, kind, spec.figure_level, target, layer=LAYER,
    )
    return Assignment(roles={}, groups=[], color=None, figure_level=target)


def with_requirements_for(
    assignment: Assignment, table: LongTable, kind: "PlotKind"
) -> Assignment:
    """Give ``kind`` what it needs to draw anything, changing as little as possible.

    * A distribution kind (box, violin, band) needs a sample. If nothing is
      collapsed, the **deepest plain factor not already grouping** is
      collapsed — with the opening state that is the key just outside the
      grouped one (``speed`` beside a grouped ``trial``), so the sample is the
      closest-to-the-data key still available and the figure count shrinks by
      exactly one factor. Not the grouped key itself: that is the mark the
      user is looking at.
    * Spaghetti needs two grouping layers. If it has fewer, the deepest plain
      iterated factor becomes the innermost layer — the lines.

    Only a PLAIN factor is eligible. Collapsing a variant factor pools two
    pipelines' results, which ``validate`` refuses outright — doing it here
    would answer a greyed-out kind with an error message, which is worse.
    """
    roles = dict(assignment.roles)
    groups = list(assignment.groups)
    plain = [f.name for f in _plain(table)]
    candidates = [n for n in plain if roles.get(n) is Role.ITERATE]

    if kind in UNIVARIATE_KINDS and not has_sample(roles):
        # A histogram counts the sample, so the opening state's own grouped
        # level (one mark per trial) IS the sample it wants: every grouping
        # layer becomes the collapse, and only a variant axis (never pooled,
        # see below) stays grouped. Falls back to the distribution kinds' rule.
        movable = [name for name in groups if name in plain]
        if movable:
            for name in movable:
                roles[name] = Role.COLLAPSE
            kept = [name for name in groups if name not in movable]
            color = assignment.color if assignment.color in kept else None
            return Assignment(roles=roles, groups=kept, color=color)
        chosen = _deepest(candidates, table)
        if chosen is not None:
            roles[chosen] = Role.COLLAPSE
    elif kind in SAMPLE_NEEDING_KINDS and not has_sample(roles):
        chosen = _deepest(candidates, table)
        if chosen is not None:
            roles[chosen] = Role.COLLAPSE
    elif kind is PlotKind.SPAGHETTI and len(groups) < 2:
        chosen = _deepest(candidates, table)
        if chosen is not None:
            roles[chosen] = Role.GROUP
            groups.insert(0, chosen)
    return Assignment(roles=roles, groups=groups, color=assignment.color)


@takes_compiled
def role_for_new_grouping(
    spec: PlotSpec, table: LongTable, factor: str | None = None
) -> Role:
    """The role a grouping the user has just ticked should take.

    ``factor`` names it when it is already in the spec; ``None`` asks the same
    question about a grouping not yet added, which is what ``capability``
    publishes so the panel can apply the answer without a round trip per
    checkbox.

    A grouping ticked in the Grouping section IS a request for one mark per
    level, so the answer is ``GROUP`` — placed innermost by ``ordered_groups``'
    depth rule — unless the labelled tick layers are already at
    ``MAX_X_LAYERS``, in which case it becomes a facet (separate panels),
    which still keeps the levels apart. Returning a role that quietly does
    nothing is the failure this function exists to prevent.

    A factor that already carries a role keeps it: re-ticking something, or
    re-applying a picker, must never overwrite a decision already made.
    """
    existing = spec.roles.get(factor) if factor else None
    if existing is not None:
        return existing

    layers = grouping_layers(spec, table)
    if layers.ticks and len(layers.labelled_ticks) >= MAX_X_LAYERS:
        return Role.FACET
    return Role.GROUP


def default_layer_kind(table: LongTable, measure: str, lead_kind: "PlotKind | None" = None) -> "PlotKind":
    """The plot type a layer takes when its variable is chosen (a blank
    layer has none; levels-first plan, Stage 2). The one owner:

    * on a plot that draws nothing yet, the type the variable opens on
      (:func:`default_spec`);
    * otherwise the first shown layer's type when it can draw this
      variable's shape (two layers of one type stack and compare), else the
      variable's own default. An axis line is never a default.

    ``table`` is the variable's own table."""
    from .capability import kinds_for_shape
    from .spec import PlotKind

    own = default_spec(table, measure).layers[0].kind
    chosen = own
    if lead_kind is not None and lead_kind not in (PlotKind.CUSTOM, PlotKind.AXIS_LINE):
        if lead_kind is PlotKind.BAND:
            lead_kind = PlotKind.LINE  # one type; the level says which (levels.settle)
        possible = kinds_for_shape(table.shape_of(measure))
        if possible is not None and lead_kind in possible:
            chosen = lead_kind
    Log.info(
        "[layers] default type for %s: %s (its own: %s, the first layer's: %s)",
        measure, chosen, own, lead_kind, layer=LAYER,
    )
    return chosen


def default_spec(table: LongTable, measure: str | None = None) -> PlotSpec:
    """
    The plot a variable opens on: ONE layer named after it, drawing its
    default variant (latest code, first parameter values: ``variants.
    slot_selection``) with the default kind for its shape, plus default roles
    and a facet grid wide enough for its fields.

    ``table`` is the VARIABLE's own table (``source.get_table([variable])``);
    the layer's rows are narrowed exactly as ``source.layer_table`` will
    narrow them (``reduce.layers``, the one owner), so the roles describe the
    figure that is drawn. Opening on a variable is "empty plot + add a layer"
    (plan rev 4); this is the backend half of that, shared by the GUI and a
    library caller (CLAUDE.md NOTE 3).
    """
    from .capability import default_plot
    from .compiled import Y_MEASURE
    from .spec import Filter, FacetOptions, Layer, PlotKind, Slot, YAxis, grid_shape_for

    from ..reduce.layers import build_layer_table

    measure = measure or (table.measure_names[0] if table.measures else None)
    if measure is None:
        raise RoleError("This table has no measures to plot.")

    layer = Layer(name=measure, kind=PlotKind.POINT, slots={"value": Slot(measure)})
    resolved = build_layer_table(PlotSpec(layers=[layer]), lambda _variable, _groups: table)
    # A plot level, not explicit roles (Stage 5): the level is shown in the
    # Figure group and `figure_level_roles` derives every key's role, so a
    # fresh plot and one the user set a level on are the same kind of spec.
    level = default_figure_level(resolved, Y_MEASURE)
    if level is None:
        assignment = default_assignment(resolved, Y_MEASURE)
        roles, n_groups = assignment.roles, len(assignment.groups)
    else:
        # The spec stores no roles: the level derives them on every resolve.
        # `roles` here is only what that derivation gives, to pick the kind,
        # the facet width and the y-limit scope.
        assignment = Assignment(roles={}, groups=[], color=None)
        roles = figure_level_roles(PlotSpec(layers=[layer], figure_level=level), resolved)
        n_groups = sum(1 for role in roles.values() if role is Role.GROUP)
    kind = default_plot(resolved.shape_of(Y_MEASURE), roles, n_groups=n_groups) or PlotKind.POINT
    layer = replace(layer, kind=kind)

    # A WIDE table opens on its first field only. 80 fields faceted at once was
    # 80 panels × 1,195 figures — ~35 s before anything appeared, for a figure
    # too dense to read at 8×6 in (2026-09-25). The user ticks more fields in
    # the field filter; up to WIDE_FIELD_LIMIT they all open faceted as before.
    filters = []
    visible_levels: dict[str, int] = {}
    for fld in resolved.field_factors:
        if len(fld.levels) > WIDE_FIELD_LIMIT:
            filters.append(Filter(column=fld.name, include=[fld.levels[0]]))
            visible_levels[fld.name] = 1
            Log.info(
                "default_spec(%s): %d field(s) in %r — opening on the first, %r "
                "(more than %d open one at a time; tick others in the filter)",
                measure,
                len(fld.levels),
                fld.name,
                fld.levels[0],
                WIDE_FIELD_LIMIT,
                layer=LAYER,
            )

    # A 13-muscle struct wants a grid, not a 13-wide strip of subplots. The
    # arithmetic lives in grid_shape_for so the panel, the renderer and this
    # default cannot disagree about what "auto" means. Only the width is pinned:
    # leaving n_rows open lets the height follow the panel count if the data
    # gains a field.
    facet_panels = math.prod(
        [
            visible_levels.get(f.name, len(f.levels))
            for f in resolved.factors
            if roles.get(f.name) is Role.FACET
        ]
        or [0]
    )
    _, n_cols = grid_shape_for(facet_panels) if facet_panels > 1 else (1, None)

    # Y limits per PANEL from the start: every factor that separates figures or
    # subplots is in the scope, so each panel autoscales to its own data and
    # the limits are computed over one panel's samples at a time — not one
    # range over the whole dataset, which on a large variable was most of the
    # opening cost (`build_plan y_limits`). The user unchecks factors to share.
    y_scope = [
        f.name for f in resolved.factors if roles.get(f.name) in (Role.ITERATE, Role.FACET)
    ]

    spec = assignment.apply(
        PlotSpec(
            layers=[layer],
            figure_level=level,
            facet=FacetOptions(n_cols=n_cols),
            y_axis=YAxis(scope=y_scope),
            filters=filters,
        )
    )
    Log.info(
        "[layers] default plot for %s: one layer, kind=%s, figure level=%s, roles=%s",
        measure, kind, level, {k: str(v) for k, v in roles.items()}, layer=LAYER,
    )
    return spec
