"""
``PlotSpec`` — the serializable description of a plot.

This is the load-bearing object of the whole package. The interactive GUI does
not produce pictures; it produces a ``PlotSpec``, and everything downstream
(resolution, rendering, code generation, and the pipeline ``plot_`` endpoint)
is a pure function of one. Keeping it small, serializable, and diffable is what
lets an inherently visual tool participate in a reproducible pipeline.

See ``docs/claude/plotting-library-design.md`` for the reasoning.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import asdict, dataclass, field, replace
from enum import Enum
from typing import Any

from ..reduce.compare import Comparison
from .derived import DerivedKey
from ..reduce.diffbars import DifferenceBar, Derived, StatMarks
from ..reduce.legendplace import LEGEND_AUTO
from ..reduce.panels import Y_TITLES_EVERY_PANEL, PanelOverride
from scistacklog import Log

LAYER = "scistackplot"


#: The factor naming the layer of each row of a stacked table
#: (``reduce.layers``): present with 2+ layers, and what ``colors["Layer"]``
#: and panel sharing key on. Owned here so :meth:`PlotSpec.ordered_groups`
#: can place it; ``model.compiled`` re-exports it.
LAYER_FACTOR = "Layer"


def _with_layers_placed(order: list[str], groups: list[str], ordered: list[str]) -> list[str]:
    """``ordered`` (grouping layers, innermost first) with the ``Layer``
    grouping where the plot's own order puts it (``PlotSpec.key_order``
    naming :data:`LAYER_FACTOR`; plan-plot-grouping-variables-as-keys, Stage
    3): every grouping the order lists after the layers, or does not list,
    is inside each layer's cluster; the ones listed before it are outside.
    Unchanged when the order does not name the layers (they stay innermost)
    or an explicit ``groups`` already places them. A module function:
    ``CompiledSpec.ordered_groups`` calls ``PlotSpec.ordered_groups`` on
    itself."""
    if LAYER_FACTOR not in order or LAYER_FACTOR not in ordered or LAYER_FACTOR in groups:
        return ordered
    above = set(order[: order.index(LAYER_FACTOR)])
    others = [name for name in ordered if name != LAYER_FACTOR]
    inside = [name for name in others if name not in above]
    outside = [name for name in others if name in above]
    return [*inside, LAYER_FACTOR, *outside]


class Role(str, Enum):
    """
    What a factor column does in a plot.

    Every factor carries exactly **one** role. That invariant is the whole
    reason this enum exists: the R/Shiny proof of concept spread the same
    information across four independent widgets and spent most of its length
    keeping them consistent with each other via ``setdiff``.

    Four roles, in two panes (docs/claude/grouping-and-collapse.md):

    * **Grouping pane** — ``GROUP``: one *mark* per level combination, where a
      mark is whatever the kind draws (a bar, a box, a line). The grouped
      factors are ORDERED by :attr:`PlotSpec.groups`, innermost first, and one
      of them may be tagged as the colour (:attr:`PlotSpec.color`). Colour is
      not a role: it never split data, it labelled a split that a grouping
      layer had already made.
    * **Factors pane** — ``FACET`` (one subplot per level), ``ITERATE`` (one
      figure per level) and ``COLLAPSE`` (averaged away). The outermost
      collapsed key is the *sample* the kind's statistic is computed over.

    The old ``X`` / ``COLOR`` / ``AGGREGATE`` / ``FREE`` vocabulary is gone
    outright (2026-09-17): ``FREE`` meant "let the kind decide", which is the
    ambiguity the two-pane model removes, and a saved spec carrying it is
    refused by :meth:`PlotSpec.from_dict` rather than guessed at.
    """

    GROUP = "group"              # one mark per level; ordered by PlotSpec.groups
    FACET = "facet"              # one subplot per level
    ITERATE = "iterate"          # separate FIGURE per level (fan-out)
    COLLAPSE = "collapse"        # averaged away; outermost collapsed key = sample

    def __str__(self) -> str:
        return self.value


#: Role strings this version no longer reads. Listed so ``from_dict`` can
#: refuse them by name instead of failing with a bare ``ValueError`` from the
#: enum — and so the message can say what replaced them.
LEGACY_ROLE_VALUES = ("x", "color", "aggregate", "free")

#: How many LABELLED tick layers a categorical x axis may carry — grouping
#: layers minus the coloured one, which is labelled by the legend instead.
#: Three is not arbitrary: a fourth level of nesting cannot be read off an
#: axis, and the label stack below the plot grows taller than the plot.
MAX_X_LAYERS = 3


class PlotKind(str, Enum):
    """The visual form of the plot."""

    #: x–y: one marker per location, the ``x`` slot against the ``y`` slot.
    SCATTER = "scatter"
    #: x–y like SCATTER, the markers joined in x order.
    CONNECTED = "connected"
    #: One marker per row at its schema-key tick (categorical x).
    POINT = "point"
    STRIP = "strip"          # POINT with categorical jitter
    SPAGHETTI = "spaghetti"  # markers + one polyline per replicate (scalar, categorical x)
    LINE = "line"            # one polyline per series (1-D measures)
    BOX = "box"              # distribution per x position
    VIOLIN = "violin"        # distribution per x position, density
    BAR = "bar"              # statistic per x position, with error bar
    HBAR = "hbar"            # BAR transposed: categories up the left, values along x
    BAND = "band"            # statistic line + shaded error region (1-D)
    HEATMAP = "heatmap"      # 2-D matrix
    HISTOGRAM = "histogram"  # the measure's values binned on x; count (or %) on y
    KDE = "kde"              # the measure's kernel density estimate along x; density on y
    REGRESSION = "regression"  # the x slot vs the y slot + line of best fit, R², p
    #: A scalar drawn as lines across another layer's numeric axis
    #: (``Layer.axis``): never marks of its own (``slots.is_axis_line``).
    AXIS_LINE = "axis_line"
    #: The user's own ``plot_`` function draws the figure
    #: (:attr:`PlotSpec.custom` names it). Never offered in the kind grid of a
    #: variable — Plot Studio opens on it from the ``plot_`` node — so the grid
    #: walks :data:`BUILTIN_KINDS`, not this enum.
    CUSTOM = "custom"

    def __str__(self) -> str:
        return self.value

    @property
    def label(self) -> str:
        """What a message calls the kind ("density curve", not "kde")."""
        return _KIND_LABELS.get(self.value, self.value.replace("_", " "))


#: The kinds whose value is not what a person calls them.
_KIND_LABELS = {"kde": "density curve", "hbar": "horizontal bar", "custom": "custom plot"}


#: The kinds this package draws itself: every kind but ``CUSTOM``. The one
#: statement of "which kinds a variable's kind grid can offer", so a loop over
#: the enum never offers the user's function as a built-in.
BUILTIN_KINDS: tuple[PlotKind, ...] = tuple(
    kind for kind in PlotKind if kind is not PlotKind.CUSTOM
)


#: Kinds whose y position is ONE value per row.
#:
#: Membership is what makes a kind imply a collapse: selected on a 1-D measure,
#: any of these means "reduce each vector to one value first"
#: (:mod:`scistackplot.reduce.cell`). LINE and BAND are the kinds that read the
#: samples, and HEATMAP wants a matrix, so none of the three appear here.
SCALAR_KINDS = (
    PlotKind.SCATTER,
    PlotKind.CONNECTED,
    PlotKind.POINT,
    PlotKind.STRIP,
    PlotKind.SPAGHETTI,
    PlotKind.BOX,
    PlotKind.VIOLIN,
    PlotKind.BAR,
    PlotKind.HBAR,
    PlotKind.HISTOGRAM,
    PlotKind.KDE,
    PlotKind.REGRESSION,
)

#: Kinds whose x axis is a NUMBER LINE built from a measure, never factor
#: levels: a histogram bins the measure itself along x, a regression plots
#: the x measure. Grouping layers are series for these (``roles.grouping_
#: layers``), and the categorical machinery (ticks, brackets, Show sample,
#: compare, difference bars) does not apply.
CONTINUOUS_X_KINDS = (
    PlotKind.HISTOGRAM,
    PlotKind.KDE,
    PlotKind.REGRESSION,
    PlotKind.SCATTER,
    PlotKind.CONNECTED,
)

#: ``PlotSpec.figure_level`` for "one figure of the whole dataset": every schema
#: key is drawn inside the one figure. A sentinel, not a key name.
WHOLE_DATASET = "*"

#: ``Layer.shade``: how a plot level's individually drawn records are told apart.
SHADES: tuple[str, ...] = ("gradient", "mono")

#: ``Layer.axis`` of an :attr:`PlotKind.AXIS_LINE` layer: the axis the line
#: crosses at its value (``"x"``: vertical lines, ``"y"``: horizontal).
REFERENCE_AXES: tuple[str, ...] = ("x", "y")
#: How an axis-line layer reads its values as SHADED REGIONS
#: (``Layer.span``; ``reduce.reference.spans_of`` is the owner): ``"mask"``,
#: a true / false value per sample along the axis (each run of true is one
#: region), or ``"pairs"``, a flat list ``start, end, start, end, …``.
SPAN_MODES: tuple[str, ...] = ("mask", "pairs")

#: Kinds that draw the DISTRIBUTION of their one measure along x — binned
#: (histogram) or smoothed (KDE) — with y saying how much of it lies there.
#: The one statement of "univariate": each draws the sample, refuses an x
#: measure, takes one grouping layer as its colour, and puts a datetime
#: measure on a date x axis. Read wherever those rules are decided.
UNIVARIATE_KINDS = (PlotKind.HISTOGRAM, PlotKind.KDE)

#: Kinds that can carry a "Show sample" overlay (:attr:`PlotSpec.show_sample`):
#: the categorical kinds — a bar, box or violin summarises its sample, scatter
#: / strip draw one point per sample row, and a spaghetti draws one point per
#: line per tick (since 2026-09-21: the trials and cycles behind each
#: subject's point, placed on that subject's line) — all of which leave room
#: beside each mark for the underlying points. LINE / BAND have a numeric x
#: (no slot to place a point in) and HEATMAP has no marks.
OVERLAY_KINDS = (
    PlotKind.BAR,
    PlotKind.HBAR,
    PlotKind.BOX,
    PlotKind.VIOLIN,
    PlotKind.POINT,
    PlotKind.STRIP,
    PlotKind.SPAGHETTI,
)

#: Kinds that draw a STATISTIC per category as a bar from zero, with an error
#: bar: the one statement of "a bar", whichever way it points. Every
#: data-level rule (the summary, its error columns, the from-zero y range,
#: the datetime refusal, the fill opacity) reads this, so a horizontal bar
#: can never summarise differently from a vertical one.
BAR_KINDS = (PlotKind.BAR, PlotKind.HBAR)

#: Kinds that draw the sample's CENTRE ± ERROR rather than its rows: the
#: bars and the band. Membership is what makes ``reduce`` summarise a panel
#: into ``__y`` / ``__y_low`` / ``__y_high``.
SUMMARY_KINDS = (*BAR_KINDS, PlotKind.BAND)

#: Kinds drawn with the categories running UP THE SCREEN and the values
#: along it. Orientation is a DRAWING concern only: logically "x" stays the
#: category axis and "y" the value axis everywhere upstream of the renderers
#: (encoding, ``x_plan``, ``y_limits``, compare, Show sample, Save data), and
#: the renderers and the exported code map them onto the screen through
#: :func:`is_horizontal`. Difference bars are not drawn for these kinds
#: (``diffbars.HORIZONTAL_REASON``; user, 2026-10-26).
HORIZONTAL_KINDS = (PlotKind.HBAR,)


def is_horizontal(kind: "PlotKind | None") -> bool:
    """Whether ``kind`` puts its categories on the vertical screen axis — the
    one owner of orientation (:data:`HORIZONTAL_KINDS`)."""
    return kind in HORIZONTAL_KINDS


class Statistic(str, Enum):
    MEAN = "mean"
    MEDIAN = "median"

    def __str__(self) -> str:
        return self.value


class ErrorBand(str, Enum):
    NONE = "none"
    SD = "sd"
    SEM = "sem"
    CI95 = "ci95"
    IQR = "iqr"

    def __str__(self) -> str:
        return self.value


class MatchOp(str, Enum):
    """How a facet-layout rule tests a panel's label."""

    STARTS_WITH = "starts_with"
    ENDS_WITH = "ends_with"
    CONTAINS = "contains"
    NOT_CONTAINS = "not_contains"
    EQUALS = "equals"
    REGEX = "regex"

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True)
class Matcher:
    """
    One row (or column) of a facet grid, defined by what its panels look like.

    Naming a grid by *rules* rather than by position is what makes a layout
    reusable: "left column = names starting with L" holds for any muscle set,
    any subject, any variable, so the same arrangement can later be saved as a
    preset and applied to a different plot.
    """

    op: MatchOp = MatchOp.CONTAINS
    value: str = ""
    #: Shown as the row/column header. Defaults to the value.
    label: str | None = None

    @property
    def display(self) -> str:
        """Row/column header. An unset slot has no header, not the op's name."""
        if self.is_blank:
            return self.label or ""
        return self.label or self.value

    @property
    def is_blank(self) -> bool:
        """
        An unset slot. The grid has a fixed number of row/column slots, so most
        of them are empty most of the time, and an empty slot must mean
        "whatever is left over, in order" — never "everything".
        """
        return not self.value

    def matches(self, text: str) -> bool:
        if self.is_blank:
            # Without this, CONTAINS "" matches every panel ('' in text) and the
            # first blank slot swallows the whole grid; NOT_CONTAINS "" is the
            # same bug inverted.
            return False
        text = "" if text is None else str(text)
        needle = self.value
        if self.op is MatchOp.STARTS_WITH:
            return text.startswith(needle)
        if self.op is MatchOp.ENDS_WITH:
            return text.endswith(needle)
        if self.op is MatchOp.CONTAINS:
            return needle in text
        if self.op is MatchOp.NOT_CONTAINS:
            return needle not in text
        if self.op is MatchOp.EQUALS:
            return text == needle
        if self.op is MatchOp.REGEX:
            import re

            try:
                return re.search(needle, text) is not None
            except re.error:
                # An invalid pattern must not take the whole figure down while
                # the user is still typing it.
                return False
        return False


@dataclass(frozen=True)
class Filter:
    """A row filter applied before anything else."""

    column: str
    #: Keep rows whose value is in this list (categorical include).
    include: list[Any] | None = None
    #: Drop rows whose value is in this list.
    exclude: list[Any] | None = None
    #: Numeric range, inclusive; either bound may be None.
    minimum: float | None = None
    maximum: float | None = None


#: A number with no leading zeros whose value is integral: ``1``, ``-3``,
#: ``1.0``, ``1.00``. NOT ``01`` (leading zero) and NOT ``1.5``.
_INTEGRAL = re.compile(r"-?(?:0|[1-9]\d*)(?:\.0+)?")


def value_spellings(value: Any) -> tuple[str, ...]:
    """Every text form *value* may legitimately arrive as, sorted.

    One value crosses three layers and can pick up a different spelling in
    each: a schema key that round-tripped through DuckDB as a float reaches
    this frame as ``1.0``, while the picker -- whose tree comes from scidb --
    sends ``1``. Compared as raw text those select nothing, in silence, which
    is the worst available failure. So an integral number matches both
    spellings.

    A zero-padded string does NOT: ``"01"`` and ``"1"`` can be two genuinely
    distinct trials, and which one is identity is scidb's decision
    (docs/claude/schema-key-types.md), never a shortcut taken here.

    Sorted so :mod:`scistackplot.export.codegen` can bake the result into generated
    source and get byte-identical output for one spec.

    ``scifor.locations.value_spellings`` is the same function for combos; the
    shared cases in docs/claude/location-filter-cases.json pin them together.
    """
    text = str(value)
    if _INTEGRAL.fullmatch(text):
        whole = int(float(text))
        return tuple(sorted({text, str(whole), f"{whole}.0"}))
    return (text,)


@dataclass(frozen=True)
class LocationFilter:
    """Which schema locations to draw, as a set of hierarchy **prefixes**.

    The difference from :class:`Filter` is the whole reason this exists.
    ``Filter`` holds one include-list per column, so a set of them can only ever
    express a **Cartesian product**: ``subject ∈ {01,02} × trial ∈ {3,7}``. That
    is the right shape for "narrow this factor", and the wrong shape for a
    hierarchical location picker, where the user ticks boxes on a tree and means
    something ragged — *all* of subject 01, plus only trials 1–3 of subject 02.
    Real datasets are ragged (subject 01 ran eight trials, subject 02 ran five),
    so the Cartesian form is not merely less expressive, it names combinations
    that never existed.

    Worse, in a tree UI the per-column form is actively misleading: unticking
    ``S01 / trial 3`` would silently drop trial 3 from *every* subject, because
    there is only one ``trial`` include-list to edit.

    ``include`` is a list of prefixes, each a list of ``[key, value]`` pairs
    outermost first: ``[["subject", "01"]]`` is all of subject 01,
    ``[["subject", "02"], ["trial", "3"]]`` is one trial. Storing the **minimal
    covering set** (collapse a fully-ticked parent to its own short prefix) is
    what keeps a later-added trial inside an already-selected subject instead of
    silently outside it.

    **A prefix names its keys rather than relying on position**, and that is not
    verbosity. A dataset schema is a linear hierarchy but a *saved location* need
    not fill it: a cross-cutting result saved at ``subject`` + ``speed`` with
    ``timepoint`` NULL is a supported, documented shape
    (docs/claude/schema-hierarchy-contiguity.md), and its location is
    ``[["subject","01"], ["speed","SSV"]]``. Read positionally against the
    schema, that second value would be matched against ``timepoint`` — selecting
    nothing, in silence. Naming the key makes the hole impossible to
    misinterpret, and it means the picker sends a node's own path back verbatim
    with no translation step to get wrong.

    An empty filter -- no ``include`` prefixes and no ``exclude_levels`` -- is
    **inert**: it constrains nothing, matching the rule an unfilled variant row
    follows (docs/claude/plot-variant-rows.md §3). Clicking into a picker is
    not a statement about the data.

    Values are compared as text, like every other selection that crosses JSON,
    with one documented exception: :func:`value_spellings`. The whole rule,
    including the cases both sides are tested against, is
    docs/claude/location-filter-semantics.md.
    """

    #: Schema keys, outermost first. Display order only — matching reads the
    #: keys named inside each prefix, never this list's positions.
    keys: list[str] = field(default_factory=list)
    #: Prefixes to keep. Lists rather than tuples so JSON and TOML round-trip
    #: with no conversion; :meth:`prefixes` is the tuple view for matching.
    include: list[list[list[str]]] = field(default_factory=list)
    #: ``{key: [levels]}`` dropped wherever they appear — a standing RULE, not
    #: a set of places, and the half ``include`` cannot express.
    #:
    #: Unticking one trial of one subject is ragged and belongs in ``include``.
    #: Unticking a *session* means "that session is out, everywhere, including
    #: in data that does not exist yet": exploding it into prefixes would
    #: enumerate today's subjects and freeze them, so a subject added next
    #: month would vanish entirely rather than merely lose that session. Both
    #: halves are needed, and a location survives only if ``include`` covers it
    #: AND no level rule names one of its values.
    exclude_levels: dict[str, list[str]] = field(default_factory=dict)

    def excluded(self) -> dict[str, tuple[str, ...]]:
        """``exclude_levels`` as text, empty lists dropped.

        An empty list means "nothing excluded" and must be INERT rather than a
        rule matching nothing, or :meth:`is_empty` would report a filter where
        there is none and every fast path would be skipped for no reason.
        """
        out: dict[str, tuple[str, ...]] = {}
        for key, values in (self.exclude_levels or {}).items():
            levels = tuple(dict.fromkeys(str(value) for value in values))
            if levels:
                out[str(key)] = levels
        return out

    def prefixes(self) -> list[tuple[tuple[str, str], ...]]:
        """``include`` as tuples of ``(key, value)`` text pairs, empties dropped."""
        out = []
        for entry in self.include:
            prefix = tuple(
                (str(pair[0]), str(pair[1])) for pair in entry if len(pair) == 2
            )
            if prefix:
                out.append(prefix)
        return out

    def is_empty(self) -> bool:
        return not self.prefixes() and not self.excluded()

    def to_dict(self) -> dict:
        return {
            "keys": list(self.keys),
            "include": [
                [[str(pair[0]), str(pair[1])] for pair in entry if len(pair) == 2]
                for entry in self.include
            ],
            "exclude_levels": {
                key: list(values) for key, values in self.excluded().items()
            },
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "LocationFilter":
        return cls(
            keys=list(raw.get("keys") or []),
            include=[
                [[str(pair[0]), str(pair[1])] for pair in entry if len(pair) == 2]
                for entry in (raw.get("include") or [])
            ],
            exclude_levels={
                str(key): [str(value) for value in values]
                for key, values in (raw.get("exclude_levels") or {}).items()
            },
        )


@dataclass(frozen=True)
class FactorVariable:
    """A variable joined in as a FACTOR rather than plotted, or one column of it.

    ``column`` is what makes a wide table usable: a Demographics variable loaded
    from a spreadsheet stores one column per field (``Age``, ``Sex``,
    ``InterventionGroup``), so the variable as a whole has no single value to
    group by, and naming the column is the only way to say which question is
    being asked. ``column=None`` means the variable itself, which is the
    single-data-column case (a per-subject ``Condition``).

    Frozen because :meth:`scistackplot.sources.base.BaseSource.get_table`
    memoizes on the tuple of these.
    """

    variable: str
    column: str | None = None
    #: Which VARIANT of the grouping variable supplies the labels, as a
    #: selection keyed by frame column — the same plain-data shape
    #: :attr:`Slot.variant` uses, and for the same two hard reasons: it
    #: round-trips through JSON-RPC and through a generated docstring, and
    #: ``scistackplot`` must keep working with no scidb installed.
    #:
    #: Stored as a tuple of pairs rather than a dict because this class is
    #: frozen AND hashable — ``BaseSource.get_table`` memoizes on a tuple of
    #: these, so a dict field would make the memo key unhashable. Construct it
    #: with a dict (``FactorVariable("Demographics", "Sex", {"Code:load":
    #: "latest"})``); read it back through :attr:`selection`.
    #:
    #: Empty means **nothing said**, not "latest": every variant of the variable
    #: contributes, and where that leaves two labels for one schema location the
    #: join warns and takes the first. The picker always writes an explicit pin
    #: (defaulting to latest), so the empty case is a hand-written spec or one
    #: predating this field.
    variant: tuple[tuple[str, Any], ...] = ()
    #: What the KEY is called, when that is not the column's own name: a
    #: project's variable key that was renamed (``cycle_side`` for
    #: ``SegmentedXSENS.side``; ``scidb.store.derived_keys``). None, the
    #: usual case: the column's own name. :attr:`factor_name` is the one
    #: reader.
    name: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "variant", _hashable_selection(self.variant))
        named = str(self.name).strip() if self.name else None
        object.__setattr__(self, "name", named if named and named != self.source_name else None)

    @property
    def selection(self) -> dict[str, Any]:
        """:attr:`variant` as the dict every selection consumer expects."""
        return {key: value for key, value in self.variant}

    @property
    def source_name(self) -> str:
        """The column as the variable's OWN frame names it (the column's name,
        or the variable's when it has one column): what a plot endpoint
        receives from ``as_table`` (``scifor.foreach._prepare_input`` keeps
        schema keys plus the selected column)."""
        return self.column or self.variable

    @property
    def factor_name(self) -> str:
        """The column this factor occupies in the long table. THE one
        statement of it: every role, filter, formula and the generated code
        read this.

        The **column's own name** (:attr:`source_name`), not
        ``Variable.column``, so the interactive path and the generated code
        agree with no rename on either side; or :attr:`name` when the key was
        given one of its own, in which case the two places the column arrives
        (the source's join, the generated function) rename it from
        :attr:`source_name`. A name that collides with something already in
        the frame is refused where the join happens — never silently merged
        over.
        """
        return self.name or self.source_name

    @property
    def qualified(self) -> str:
        """``Variable.column`` (or ``Variable``): which recorded values these
        are, whatever the key is called."""
        return f"{self.variable}.{self.column}" if self.column else self.variable

    @property
    def label(self) -> str:
        """How the GUI names it — qualified, because a bare column name does not
        say which variable it came from once two sheets are in play. A key
        given a name of its own reads as that name."""
        return self.name or self.qualified

    def is_own_column(self, measure: str) -> bool:
        """Whether this grouping is a column of the PLOTTED variable itself.

        ``Gait.Side`` grouping a ``Gait`` figure: the label is already on every
        row it describes, so it is carried with the row rather than JOINED on
        schema keys — a join would have to guess which record of a location a
        label belongs to, and the grouping's own variant pin would be a second,
        possibly different, answer to "which record" than the measure's.

        The ONE definition of this rule. The interactive table
        (``ScidbSource.get_table``), the generated function and the generated
        endpoint all ask here, so the preview and the export cannot disagree
        about which groupings arrive as their own input.
        """
        return self.column is not None and self.variable == measure

    def to_dict(self) -> dict:
        return {
            "variable": self.variable,
            "column": self.column,
            # A dict on the wire, a tuple in memory. JSON has no tuples, and the
            # GUI edits this as an object like every other selection.
            "variant": self.selection,
            # Written only when the key has a name of its own, so every
            # stored grouping reads as before.
            **({"name": self.name} if self.name else {}),
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "FactorVariable":
        return cls(
            variable=raw["variable"],
            column=raw.get("column"),
            variant=raw.get("variant") or (),
            name=raw.get("name"),
        )


#: The third element of a ``PlotSpec.key_matches`` entry whose keys must
#: DIFFER (``("MuscleSide", "side", "ne")``). Two elements: they must agree.
KEY_MATCH_DIFFER = "ne"


def key_match(raw: Any) -> tuple[str, ...]:
    """One ``PlotSpec.key_matches`` entry as it is stored: ``(left, right)``
    for keys that must agree, ``(left, right, "ne")`` for keys that must
    differ. The one reader of the wire form; ``reduction.MatchKeys.of`` is
    the one reader of the stored form."""
    left, right = str(raw[0]), str(raw[1])
    op = str(raw[2]) if len(raw) > 2 and raw[2] is not None else "eq"
    if op not in ("eq", KEY_MATCH_DIFFER):
        raise ValueError(
            f"key_matches entry {list(raw)!r}: the comparison is {op!r}, "
            f"which is neither 'eq' (the keys agree) nor {KEY_MATCH_DIFFER!r} (they differ)."
        )
    return (left, right, KEY_MATCH_DIFFER) if op == KEY_MATCH_DIFFER else (left, right)


def _hashable_selection(raw: Any) -> tuple[tuple[str, Any], ...]:
    """A variant selection as a hashable, order-stable tuple of pairs.

    Accepts the dict form callers naturally write and the tuple form a
    round-trip hands back. **List values become tuples**: a selection may name
    several levels (``{"bandpass.low_hz": ["20", "50"]}`` — membership, the same
    semantics ``scidb.store.database._match_branch_param`` gives a list-valued
    ``Variant`` kwarg), and a list inside a frozen dataclass makes the whole
    thing unhashable, which would break ``get_table``'s memo the moment anyone
    pinned a subcube.

    Sorted by key so two selections written in different orders are the same
    object — and therefore the same cache key.
    """
    if not raw:
        return ()
    items = raw.items() if isinstance(raw, dict) else raw
    normalised = []
    for key, value in items:
        if isinstance(value, (list, tuple, set, frozenset)):
            # Sorted for the same reason the keys are: {"20", "50"} and
            # {"50", "20"} select identically and must not be two cache keys.
            # Tuples included, so normalising is idempotent — this runs again on
            # every round-trip through `from_dict`.
            value = tuple(sorted(value, key=str))
        normalised.append((str(key), value))
    return tuple(sorted(normalised, key=lambda pair: pair[0]))


def _factor_variable_from_raw(raw: Any) -> FactorVariable:
    """Read one ``factor_variables`` entry, refusing the old flat form loudly.

    Grouping variables used to be bare names. A spec written before columns
    existed still parses everywhere else, so the failure would otherwise be a
    ``TypeError: string indices must be integers`` from three frames down —
    say what it is and how to fix it instead.
    """
    if isinstance(raw, str):
        raise ValueError(
            f"factor_variables entry {raw!r} is a bare variable name, which "
            f"this version no longer reads. Write it as "
            f'{{"variable": "{raw}"}} (or {{"variable": "{raw}", "column": '
            f'"SomeColumn"}} for one column of a wide table), or re-tick the '
            f"grouping in Plot Studio's Grouping section."
        )
    return FactorVariable.from_dict(raw)


@dataclass(frozen=True)
class Aggregation:
    """Centre and spread over the SAMPLE — the outermost collapsed key's
    levels, after every inner collapse (docs/claude/grouping-and-collapse.md).

    ``pooled`` switches the collapse chain off: every collapsed key is dropped
    in ONE groupby and the sample is every pooled row, so a subject with more
    trials weighs more ("weight by N"). Off by default because the nested,
    unweighted mean is what a methods section means by "mean across
    subjects"; on is the deliberate alternative, and the checkbox says which.
    A property of the whole chain, not of one key, which is why it lives here
    and not on a role.
    """

    statistic: Statistic = Statistic.MEAN
    error: ErrorBand = ErrorBand.SD
    pooled: bool = False


class BinMode(str, Enum):
    """How a histogram's bins are chosen (``scistackplot.reduce.bins`` owns the rule)."""

    AUTO = "auto"    # numpy's "auto" estimator, seaborn's default too
    COUNT = "count"  # HistogramOptions.bin_count equal bins over the range
    WIDTH = "width"  # HistogramOptions.bin_width wide, anchored at a multiple of it

    def __str__(self) -> str:
        return self.value


class HistStat(str, Enum):
    """What a histogram bar's height is. Percent and density are per colour
    level within a panel (seaborn ``common_norm=False``; user, 2026-10-22)."""

    COUNT = "count"
    PERCENT = "percent"
    DENSITY = "density"

    def __str__(self) -> str:
        return self.value


class HistMultiple(str, Enum):
    """How the histograms of several colour levels share one panel."""

    LAYER = "layer"  # overlaid, translucent (the default; user, 2026-10-22)
    STACK = "stack"
    DODGE = "dodge"  # side by side within each bin

    def __str__(self) -> str:
        return self.value


#: Default bin count for :attr:`BinMode.COUNT` when none is typed.
DEFAULT_BIN_COUNT = 10


@dataclass(frozen=True)
class HistogramOptions:
    """A histogram's bins and bar heights. Inert on every other kind.

    One bin mode is active at a time (user, 2026-10-22). ``bin_width`` is a
    number on a numeric axis or a duration text (``"1h"``, ``"7D"``,
    ``"30min"``) on a datetime one; fixed durations only, no months.
    ``range_min`` / ``range_max`` clip the binned range (a number, or ISO
    date text on a datetime axis); None = the data's own extent.
    ``scistackplot.reduce.bins`` is the one reader.
    """

    bins: BinMode = BinMode.AUTO
    bin_count: int | None = None
    bin_width: float | str | None = None
    range_min: float | str | None = None
    range_max: float | str | None = None
    stat: HistStat = HistStat.COUNT
    multiple: HistMultiple = HistMultiple.LAYER
    #: Values that get a bar of their own (e.g. 0, often a special value):
    #: taken out of the regular bins and drawn in their own hatched slot LEFT
    #: of the range, ascending (user, 2026-11-01). Numbers; inert on a
    #: datetime measure and under the density stat, with a note.
    exact_values: tuple[float, ...] = ()
    #: A bar counting the NaN values, in its own slot RIGHT of the range. On
    #: by default (user, 2026-11-01: data is never dropped silently); drawn
    #: only when the figure has NaNs. Inert like ``exact_values``.
    show_nan: bool = True

    def to_dict(self) -> dict:
        return {
            "bins": str(self.bins),
            "bin_count": self.bin_count,
            "bin_width": self.bin_width,
            "range_min": self.range_min,
            "range_max": self.range_max,
            "stat": str(self.stat),
            "multiple": str(self.multiple),
            "exact_values": list(self.exact_values),
            "show_nan": self.show_nan,
        }

    @classmethod
    def from_dict(cls, raw: dict | None) -> "HistogramOptions":
        raw = raw or {}
        count = raw.get("bin_count")
        return cls(
            bins=BinMode(raw.get("bins", BinMode.AUTO)),
            bin_count=None if count in (None, "") else int(count),
            bin_width=_as_width(raw.get("bin_width")),
            range_min=_as_limit(raw.get("range_min")),
            range_max=_as_limit(raw.get("range_max")),
            stat=HistStat(raw.get("stat", HistStat.COUNT)),
            multiple=HistMultiple(raw.get("multiple", HistMultiple.LAYER)),
            exact_values=_as_exact_values(raw.get("exact_values")),
            show_nan=bool(raw.get("show_nan", True)),
        )


class CategoricalStat(str, Enum):
    """What a text (categorical) measure is drawn as. ``categorical`` owns
    which kinds read which (``categorical.mode_for_kind``); inert on every
    numeric measure.

    For all three, a COLLAPSED key is **pooled**, never averaged (user,
    2026-11-01): its records are merged into one bucket.
    """

    #: How many records hold each level. No sample, so no error bar and no
    #: "Show sample" — the bar IS the number of pooled records.
    COUNT = "count"
    #: The categorical equivalent of a mean: everything beneath the sample key
    #: is pooled into one % per sample unit, and the mark is the mean of those
    #: units ± the error band. "Show sample" draws the per-unit %s.
    PROPORTION = "proportion"
    #: The categories themselves, as positions on a category axis (strip,
    #: spaghetti). Nothing is summarised.
    VALUE = "value"

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True)
class CategoricalOptions:
    """How a text measure is drawn (``scistackplot.reduce.categorical`` is the one
    reader). Inert on every numeric measure, so a spec keeps it across a
    switch of measure.

    ``level`` draws one level's count or % only (``"fall"`` → "% fall"),
    instead of one mark per level. Inert in VALUE mode.
    """

    stat: CategoricalStat = CategoricalStat.COUNT
    level: str | None = None

    def to_dict(self) -> dict:
        return {"stat": str(self.stat), "level": self.level}

    @classmethod
    def from_dict(cls, raw: dict | None) -> "CategoricalOptions":
        raw = raw or {}
        level = raw.get("level")
        return cls(
            stat=CategoricalStat(raw.get("stat", CategoricalStat.COUNT)),
            level=None if level in (None, "") else str(level),
        )


@dataclass(frozen=True)
class BarOptions:
    """How a bar plot's coloured bars share one tick. Inert on every other
    kind, and plan-irrelevant: stacking only moves bars that are already
    computed.

    ``stack`` piles the colour layer's bars on top of each other instead of
    side by side — the 100% stacked bar when the measure is a text measure's
    % per level. A stacked bar draws no error bar (a whisker in the middle of
    a pile reads as the pile's), and the figure says so in a note. The
    renderers stack with ``render.base.stack_offsets``, the one owner of the
    arithmetic, which the y limits read too.
    """

    stack: bool = False

    def to_dict(self) -> dict:
        return {"stack": self.stack}

    @classmethod
    def from_dict(cls, raw: dict | None) -> "BarOptions":
        raw = raw or {}
        return cls(stack=bool(raw.get("stack", False)))


class FitBy(str, Enum):
    """Which points one regression line is fitted through."""

    COLOR = "color"    # one fit per colour level (pooled when uncoloured)
    POOLED = "pooled"  # one fit per panel through every point

    def __str__(self) -> str:
        return self.value


class StatsCorner(str, Enum):
    """Where in a panel the R² / p text sits."""

    UPPER_LEFT = "upper_left"
    UPPER_RIGHT = "upper_right"
    LOWER_LEFT = "lower_left"
    LOWER_RIGHT = "lower_right"

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True)
class RegressionOptions:
    """A regression plot's fitted line and its annotation. Inert on every
    other kind. The fit is ``csvstats.regression.linear_fit``; the drawing
    policy is ``scistackplot.reduce.fits``. The band is the t-based 95% CI of the
    mean response, off by default (user, 2026-10-22)."""

    fit_line: bool = True
    show_stats: bool = True
    ci_band: bool = False
    fit_by: FitBy = FitBy.COLOR
    stats_corner: StatsCorner = StatsCorner.UPPER_LEFT

    def to_dict(self) -> dict:
        return {
            "fit_line": self.fit_line,
            "show_stats": self.show_stats,
            "ci_band": self.ci_band,
            "fit_by": str(self.fit_by),
            "stats_corner": str(self.stats_corner),
        }

    @classmethod
    def from_dict(cls, raw: dict | None) -> "RegressionOptions":
        raw = raw or {}
        return cls(
            fit_line=bool(raw.get("fit_line", True)),
            show_stats=bool(raw.get("show_stats", True)),
            ci_band=bool(raw.get("ci_band", False)),
            fit_by=FitBy(raw.get("fit_by", FitBy.COLOR)),
            stats_corner=StatsCorner(raw.get("stats_corner", StatsCorner.UPPER_LEFT)),
        )


@dataclass(frozen=True)
class KdeOptions:
    """A KDE's curve (user, 2026-11-01). Inert on every other kind; the
    curve is ``scistackplot.reduce.kde``'s (``KDE_SOURCE``, one Gaussian kernel,
    Scott's bandwidth times ``bandwidth_adjust``), normalised per colour
    level within a panel like a histogram's percent.

    ``cut``: how far past the data's ends the curve runs, in bandwidths (0 =
    it stops at the smallest and largest value). ``fill``: shade under it.
    """

    bandwidth_adjust: float = 1.0
    cut: float = 0.0
    fill: bool = False

    def to_dict(self) -> dict:
        return {"bandwidth_adjust": self.bandwidth_adjust, "cut": self.cut, "fill": self.fill}

    @classmethod
    def from_dict(cls, raw: dict | None) -> "KdeOptions":
        raw = raw or {}
        adjust = _as_float(raw.get("bandwidth_adjust"))
        cut = _as_float(raw.get("cut"))
        return cls(
            bandwidth_adjust=1.0 if adjust is None else adjust,
            cut=0.0 if cut is None else cut,
            fill=bool(raw.get("fill", False)),
        )


@dataclass(frozen=True)
class FacetOptions:
    """
    How faceted panels are arranged: a grid of a known size, plus one ordering
    rule per row and per column slot.

    ``n_rows``/``n_cols`` size the grid; setting either one computes the other
    from the panel count (:func:`grid_shape_for`), so the user names a width and
    the height follows. Each slot may then carry a :class:`Matcher` that claims
    the panels whose label it matches, which is what lets an EMG figure read as
    left/right x muscle group instead of an arbitrary 4-wide flow. Blank slots
    take whatever is left over, in order.
    """

    #: Grid size. None means "compute me from the other one and the panel count".
    n_rows: int | None = None
    n_cols: int | None = None
    #: One entry per row / column slot; blank entries are unset (see Matcher.is_blank).
    rows: list[Matcher] = field(default_factory=list)
    cols: list[Matcher] = field(default_factory=list)
    share_x: bool = True
    # NOTE: there is no `share_y`. It moved to `PlotSpec.y_axis` (:class:`YAxis`)
    # and became a question with more than two answers — "which factors separate
    # the limits" rather than "do the facets share them". `share_y=True` is
    # `YAxis(scope=[])` and `share_y=False` is a scope naming every panel
    # factor; keeping both would be two controls deciding one thing.

    @property
    def row_rules(self) -> list[Matcher]:
        """Row slots that actually claim panels."""
        return [m for m in self.rows if not m.is_blank]

    @property
    def col_rules(self) -> list[Matcher]:
        return [m for m in self.cols if not m.is_blank]

    @property
    def has_rules(self) -> bool:
        return bool(self.row_rules or self.col_rules)


@dataclass(frozen=True)
class YAxis:
    """What the y axis spans — and, more importantly, **what separates spans**.

    The old control was ``FacetOptions.share_y``: one boolean, all the facets of
    a figure share limits or they do not, with figures always scaled to
    themselves. That cannot express the two things a reader actually needs —
    "every plot in this study on one scale, so I can compare them" and
    "autoscale this panel, so I can see its shape" — let alone anything between.

    So limits are **split by a set of factors**:

    ================================ ==========================================
    ``scope``                        one limit per…
    ================================ ==========================================
    ``[]``                           the whole dataset — every panel, every
                                     figure, one range
    ``["subject"]``                  subject; all that subject's facets share it
    ``["subject", "ColName"]``       subject AND facet — true per-panel
                                     autoscale
    ================================ ==========================================

    Only factors that **separate panels** may appear: ITERATE (a factor per
    figure) and FACET (a factor per subplot). A GROUP or COLLAPSE factor lives
    *within* a panel, so splitting on it would ask one axis to have two ranges;
    :func:`~scistackplot.reduce.ylimits.eligible_scope` drops those and says so rather
    than failing or silently obeying.

    ``minimum``/``maximum`` override whatever ``scope`` computed, independently:
    a floor of 0 with a computed ceiling is a normal thing to want. They are
    spelled out rather than ``min``/``max`` because those shadow builtins in
    every comprehension that touches them.
    """

    #: Panel factors that separate limits. Empty means one range for everything.
    scope: list[str] = field(default_factory=list)
    #: A number, or for a datetime axis ISO text (``"2026-07-01 12:00"``, a
    #: wall clock in the axis's zone). ``ylimits.pinned_ends`` reads both.
    minimum: float | str | None = None
    maximum: float | str | None = None

    @property
    def is_manual(self) -> bool:
        """Whether BOTH ends are pinned — the case that needs no data at all."""
        return self.minimum is not None and self.maximum is not None

    def to_dict(self) -> dict:
        return {
            "scope": list(self.scope),
            "minimum": self.minimum,
            "maximum": self.maximum,
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "YAxis":
        return cls(
            scope=list(raw.get("scope") or []),
            minimum=_as_limit(raw.get("minimum")),
            maximum=_as_limit(raw.get("maximum")),
        )


def _as_limit(value: Any) -> float | str | None:
    """A y-limit bound: a number, ISO date text for a datetime axis (kept as
    typed; ``ylimits.pinned_ends`` reads it), or None for "compute it"."""
    number = _as_float(value)
    if number is not None or not isinstance(value, str) or not value.strip():
        return number
    try:
        import pandas as pd

        pd.Timestamp(value.strip())
    except (TypeError, ValueError):
        return None
    return value.strip()


def _as_width(value: Any) -> float | str | None:
    """A histogram bin width: a number, or duration text kept as typed
    (``bins.parse_width`` reads and validates it), or None."""
    number = _as_float(value)
    if number is not None or not isinstance(value, str) or not value.strip():
        return number
    return value.strip()


def _as_exact_values(value: Any) -> tuple[float, ...]:
    """A histogram's single-value bins: numbers, ascending, each once. A
    GUI box arrives as text (``"0, -1"``); an entry that is no number is
    dropped here and never reaches ``bins`` (the box shows what was kept)."""
    if value is None or value == "":
        return ()
    if isinstance(value, str):
        value = value.replace(";", ",").split(",")
    elif not isinstance(value, (list, tuple)):
        value = [value]
    numbers = {n for n in (_as_float(v) for v in value) if n is not None and n == n}
    return tuple(sorted(numbers))


def _as_float(value: Any) -> float | None:
    """A y-limit bound, or None for "compute it".

    An empty box in the GUI arrives as ``""``, and ``float("")`` raises — which
    would make clearing a limit an error rather than the way you ask for the
    computed one.
    """
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class Slot:
    """One input of a layer: a variable and exactly ONE variant of it.

    A slot is what the rail calls a Variable Variant. ``variant`` names one
    value per variant axis of the variable, keyed by **frame column**
    (``"Code:bandpass"``, ``"bandpass.low_hz"``), so a spec survives JSON-RPC
    and the docstring round trip (``codegen.extract_spec``) with no scidb
    installed. A value is ONE level (``"20"``), or ``"latest"`` on a code axis:
    the newest version of that function that produced the variable anywhere
    in the project (one version, never per location; user, 2026-12-09). An
    axis the slot does not name takes its default (latest code, the first
    parameter value in declared order) when the data is loaded
    (``reduce.variants``). A list ("any of these") is refused: one slot is one
    variant, and comparing two is two layers.

    The slots of one layer are independent (user, 2026-12-09): each is
    narrowed to its own variant first, then they are matched on schema keys
    only, a coarser slot broadcast onto the finer rows.
    """

    variable: str
    variant: dict[str, str] = field(default_factory=dict)
    #: Code versions a reopened saved plot draws, ``{"Code:fn": "v3"}``:
    #: translated by ``scistackplotdb.saved`` from the function hashes stored
    #: at save time (ordinals renumber after a delete; hashes do not). Beats
    #: the slot's own value for that column.
    frozen: dict[str, str] = field(default_factory=dict)
    #: True: this slot always draws the latest code and a saved plot never
    #: freezes it ("switch to latest" on a saved plot with newer data).
    follow_latest: bool = False
    #: Which COLUMNS of a table-valued variable this slot draws (the
    #: variable's field names, as the plot catalog lists them:
    #: ``describe()["measures"][].columns``, a struct column's fields under
    #: ``<column>.<field>``). None = every plottable column. Per slot, so two
    #: layers can draw different columns of one table. Applied as the slot
    #: loads (``reduce.layers.select_columns``, the one reader); inert on a
    #: single-column variable. The plot's twin of scidb's ``Var[[...]]``.
    columns: tuple[str, ...] | None = None

    @property
    def pinned(self) -> dict[str, str]:
        """The variant as written into exported code: ``variant`` with the
        ``frozen`` versions over it (unless ``follow_latest``). The one
        statement of that rule for code generation; loading resolves the
        rest (``reduce.variants.slot_selection``)."""
        out = dict(self.variant)
        if self.frozen and not self.follow_latest:
            out.update(self.frozen)
        return out

    def to_dict(self) -> dict:
        out: dict[str, Any] = {"variable": self.variable, "variant": dict(self.variant)}
        # Written only when set, so a plain slot reads plainly in a docstring.
        if self.frozen:
            out["frozen"] = dict(self.frozen)
        if self.follow_latest:
            out["follow_latest"] = True
        if self.columns:
            out["columns"] = list(self.columns)
        return out

    @classmethod
    def from_dict(cls, raw: dict) -> "Slot":
        variable = raw.get("variable")
        if not variable:
            raise ValueError(f"A slot names no variable: {raw!r}.")
        return cls(
            variable=str(variable),
            variant=_one_variant(raw.get("variant") or {}, f"slot {variable!r}"),
            frozen=_one_variant(raw.get("frozen") or {}, f"slot {variable!r} frozen"),
            follow_latest=bool(raw.get("follow_latest", False)),
            columns=tuple(str(c) for c in raw["columns"]) if raw.get("columns") else None,
        )


def _one_variant(raw: Any, where: str) -> dict[str, str]:
    """A ``{column: level}`` map with exactly one level per column."""
    if not isinstance(raw, dict):
        raise ValueError(f"{where}: a variant is a {{column: level}} map, got {raw!r}.")
    out: dict[str, str] = {}
    for column, level in raw.items():
        if isinstance(level, (list, tuple, set, dict)):
            raise ValueError(
                f"{where}: {column!r} names {level!r}, but a slot is exactly ONE "
                f"variant. Choose one value, and add a layer for each other one."
            )
        if level is None:
            raise ValueError(f"{where}: {column!r} names no value.")
        out[str(column)] = str(level)
    return out


def layer_path(name: str, *fields: str) -> str:
    """THE path of a layer's setting in notes and design differences:
    ``layers[<name>].<field>...``. One spelling, so the GUI can show and
    match any of them (restore notes, the design diff, saved-plot notes)."""
    return ".".join([f"layers[{name}]", *fields])


@dataclass(frozen=True)
class Layer:
    """One plot type drawing its slots: the unit Plot Studio's Layer dropdown
    edits (plan ``.claude/plan-plot-studio-data-pane-cleanup.md``).

    A plot is a list of layers and nothing else says what is plotted: no
    layer, slot or variable is primary. ``model.slots`` owns which slots a
    kind has (:func:`~.slots.slots_of`), which kinds share a figure
    (:func:`~.slots.stack_group`) and whether a layer is an axis line
    (:func:`~.slots.is_axis_line`).

    The name is stored at creation and unique within the plot; it is the
    layer's level in the ``Layer`` factor (legend, colours, panel sharing,
    Save data). Everything a layer draws with is its own; the settings of the
    whole figure (level, roles, axes, text, size) are :class:`PlotSpec`'s.
    """

    name: str
    #: The plot type, or None for a layer just added ("+ Add layer" makes a
    #: blank layer: the variable is chosen first, and it brings its default
    #: type; levels-first plan, Stage 2). A layer with no type is not part of
    #: the figure (``slots.is_filled``).
    kind: PlotKind | None = None
    slots: dict[str, Slot] = field(default_factory=dict)
    #: The ``plot_`` function of a :attr:`PlotKind.CUSTOM` layer; None for
    #: every built-in kind.
    custom: CustomPlot | None = None
    #: Which panel this layer draws in under a plot level: None is its OWN
    #: panel, another layer's name shares that layer's panel
    #: (``reduce.panel_assignment``; refused with a reason when the axes'
    #: units differ).
    panel: str | None = None
    #: Whether this layer is drawn (the Layers list's checkbox). A hidden
    #: layer keeps every setting and is, to the whole pipeline, a layer that
    #: is not there: not loaded, not in the legend, Save data or exported
    #: code. ``model.slots.shown_layers`` is the one reader.
    visible: bool = True
    #: An :attr:`PlotKind.AXIS_LINE` layer's axis (:data:`REFERENCE_AXES`);
    #: inert on every other kind.
    axis: str = "x"
    #: An axis-line layer drawn as SHADED REGIONS across the axis instead of
    #: lines: how its values are read (:data:`SPAN_MODES`). None = lines.
    #: Inert on every other kind.
    span: str | None = None
    #: This layer's colour, as colour text (``colors.parse_color``). None =
    #: automatic (the project's ``[colors] default`` for a lone layer, else the
    #: palette's next colour); ``""`` = the palette even over the project's.
    #: Dormant while the figure is coloured by a key (``PlotSpec.color``).
    colour: str | None = None
    #: "Colour by": what paints THIS layer's marks, level by level. A schema
    #: key's name (``"cycle"``), or a :class:`FactorVariable`: a column of
    #: the layer's own variable (``SegmentedEMG.Side``) or another variable
    #: at one variant (``Gender``). None = the layer's own colour / the
    #: figure's. Read through ``slots.colour_by_of`` only. Honoured by axis
    #: lines (2026-12-12, plan-axis-line-columns-events-colour); drawn
    #: layers are still painted by ``PlotSpec.color`` (stage 4).
    colour_by: "FactorVariable | str | None" = None
    #: Multipliers on point diameter and line width: ``line_weight`` for this
    #: layer's own marks, ``sample_weight`` for its "Show sample" overlay.
    #: ``reduce.weights`` is the one reader.
    line_weight: float = 1.0
    sample_weight: float = 1.0
    marker_size: float = 36.0
    alpha: float = 0.85
    #: How a 1-D slot's CELLS are reduced to one value each when this layer's
    #: kind is a scalar kind (:data:`SCALAR_KINDS`; :mod:`..reduce.cell`).
    cell_statistic: Statistic = Statistic.MEAN
    #: The index column of a 1-D slot, when its variable's own is not the one
    #: to draw along (``reduce.resolve``); None = the variable's.
    index_column: str | None = None
    #: Centre and spread over the sample (:class:`Aggregation`).
    aggregate: Aggregation = field(default_factory=Aggregation)
    #: "Show sample": the collapsed keys whose data is overlaid as points on
    #: a categorical kind; ``roles.overlay_steps`` is the one reader. Inert on
    #: a kind without :data:`OVERLAY_KINDS` membership.
    show_sample: list[str] = field(default_factory=list)
    #: Whether overlay points are joined across x (None = automatic,
    #: ``roles.overlay_join``).
    join_sample: bool | None = None
    #: The shown key colouring the overlay points (``roles.overlay_color``).
    sample_color: str | None = None
    #: Whether the overlay's colour levels are in the legend.
    sample_in_legend: bool = True
    #: Compare to reference: this layer's values relative to one level of a
    #: grouping layer (``compare`` is the one owner). None = raw values.
    comparison: Comparison | None = None
    #: Inside each figure: draw the deepest key's records individually
    #: (False), or summarise them as mean ± error (True, "Summary"). Read only
    #: under a plot level (``PlotSpec.figure_level``), for numeric plots;
    #: categorical plots summarise through their kind. The layer's own since
    #: 2026-12-10 (plan-plot-per-layer-reduction): a band averaged over trials
    #: and a scatter of every trial can share a figure.
    summary: bool = False
    #: "Group by": the keys that split this layer's records into marks
    #: (schema keys and joined grouping variables, by name). Records sharing
    #: a value of every one are ONE mark: drawn as is when there is one,
    #: averaged when there are several. ``[]`` is one mark per figure. None
    #: = not said: the older :attr:`level` / ``PlotSpec.mark_level`` /
    #: :attr:`summary` decide, as before (a level is the set of keys down to
    #: it). ``model.partition`` is the one owner of what a set means and how
    #: it is drawn; set, it wins over the three older fields
    #: (plan-layer-group-by-and-colour-by, 4d-2).
    group_by: list[str] | None = None
    #: Row filters on THIS layer only ("Rows" in the layer's settings): the
    #: figure's own are ``PlotSpec.filters``. Written for a named ``where=``
    #: (a comparison key): this layer draws only the Ipsi rows while another
    #: draws them all. ``compiled._stacked_filters`` is the one reader; it
    #: turns each into the same step a figure filter is
    #: (plan-named-where-filters, stage 2).
    where: list["Filter"] = field(default_factory=list)
    #: The schema key ONE call of this layer's function gets the data of
    #: ("Call once per …"; ``model.levels`` is the owner). None = the
    #: function's default. Read only under a plot level, for numeric plots.
    level: str | None = None
    #: How this layer's individually drawn records of the deepest key are told
    #: apart (:data:`SHADES`): "gradient" shades each mark lighter to darker
    #: in the key's declared order (trial 1 → 5), "mono" draws them all in
    #: their colour. Display only.
    shade: str = "mono"
    #: The kind's own options; each is inert on every other kind.
    histogram: HistogramOptions = field(default_factory=HistogramOptions)
    regression: RegressionOptions = field(default_factory=RegressionOptions)
    kde: KdeOptions = field(default_factory=KdeOptions)
    categorical: CategoricalOptions = field(default_factory=CategoricalOptions)
    bar: BarOptions = field(default_factory=BarOptions)

    @property
    def variables(self) -> list[str]:
        """The variables this layer draws, in slot order, each once."""
        return list(dict.fromkeys(slot.variable for slot in self.slots.values()))

    def to_dict(self) -> dict:
        out: dict[str, Any] = {
            "name": self.name,
            # None (no type chosen yet) is dropped with the other nulls.
            "kind": str(self.kind) if self.kind is not None else None,
            "slots": {name: slot.to_dict() for name, slot in self.slots.items()},
            "custom": self.custom.to_dict() if self.custom else None,
            "panel": self.panel,
            "colour": self.colour,
            "line_weight": self.line_weight,
            "sample_weight": self.sample_weight,
            "marker_size": self.marker_size,
            "alpha": self.alpha,
            "cell_statistic": str(self.cell_statistic),
            "index_column": self.index_column,
            "aggregate": {
                "statistic": str(self.aggregate.statistic),
                "error": str(self.aggregate.error),
                "pooled": self.aggregate.pooled,
            },
            "show_sample": list(self.show_sample),
            "join_sample": self.join_sample,
            "sample_color": self.sample_color,
            "sample_in_legend": self.sample_in_legend,
            "comparison": self.comparison.to_dict() if self.comparison else None,
            "histogram": self.histogram.to_dict(),
            "regression": self.regression.to_dict(),
            "kde": self.kde.to_dict(),
            "categorical": self.categorical.to_dict(),
            "bar": self.bar.to_dict(),
        }
        # Inert except on an axis line, but kept when set: a spec must equal
        # its own restore, and a layer switched to a line and back keeps it.
        if self.kind is PlotKind.AXIS_LINE or self.axis != "x":
            out["axis"] = self.axis
        if self.span is not None:
            out["span"] = self.span
        # Written only when set, like the plot's own optional fields.
        if not self.visible:
            out["visible"] = False
        if self.summary:
            out["summary"] = True
        if self.level is not None:
            out["level"] = self.level
        if self.shade != "mono":
            out["shade"] = self.shade
        if self.group_by is not None:
            out["group_by"] = list(self.group_by)
        if self.where:
            out["where"] = [asdict(flt) for flt in self.where]
        if self.colour_by is not None:
            out["colour_by"] = (
                self.colour_by.to_dict() if isinstance(self.colour_by, FactorVariable) else str(self.colour_by)
            )
        return out

    @classmethod
    def from_dict(cls, raw: dict) -> "Layer":
        name = raw.get("name")
        if not name:
            raise ValueError(f"A layer has no name: {raw!r}.")
        agg = raw.get("aggregate") or {}
        axis = str(raw.get("axis") or "x")
        return cls(
            name=str(name),
            kind=PlotKind(raw["kind"]) if raw.get("kind") else None,
            slots={str(slot): Slot.from_dict(entry) for slot, entry in (raw.get("slots") or {}).items()},
            custom=CustomPlot.from_dict(raw["custom"]) if raw.get("custom") else None,
            panel=raw.get("panel"),
            visible=bool(raw.get("visible", True)),
            axis=axis if axis in REFERENCE_AXES else "x",
            span=raw.get("span") if raw.get("span") in SPAN_MODES else None,
            colour=raw.get("colour"),
            colour_by=_colour_by_from(raw.get("colour_by")),
            group_by=[str(key) for key in raw["group_by"]] if raw.get("group_by") is not None else None,
            where=[Filter(**flt) for flt in (raw.get("where") or [])],
            line_weight=float(raw.get("line_weight", 1.0)),
            sample_weight=float(raw.get("sample_weight", 1.0)),
            marker_size=float(raw.get("marker_size", 36.0)),
            alpha=float(raw.get("alpha", 0.85)),
            cell_statistic=Statistic(raw.get("cell_statistic", Statistic.MEAN)),
            index_column=raw.get("index_column"),
            aggregate=Aggregation(
                statistic=Statistic(agg.get("statistic", Statistic.MEAN)),
                error=ErrorBand(agg.get("error", ErrorBand.SD)),
                pooled=bool(agg.get("pooled", False)),
            ),
            show_sample=[str(n) for n in (raw.get("show_sample") or [])],
            join_sample=_optional_bool(raw.get("join_sample")),
            sample_color=raw.get("sample_color"),
            sample_in_legend=bool(raw.get("sample_in_legend", True)),
            comparison=(
                Comparison.from_dict(raw["comparison"]) if raw.get("comparison") else None
            ),
            summary=bool(raw.get("summary", False)),
            level=str(raw["level"]) if raw.get("level") else None,
            shade=str(raw.get("shade")) if raw.get("shade") in SHADES else "mono",
            histogram=HistogramOptions.from_dict(raw.get("histogram")),
            regression=RegressionOptions.from_dict(raw.get("regression")),
            kde=KdeOptions.from_dict(raw.get("kde")),
            categorical=CategoricalOptions.from_dict(raw.get("categorical")),
            bar=BarOptions.from_dict(raw.get("bar")),
        )


def _colour_by_from(raw: Any) -> "FactorVariable | str | None":
    """``Layer.colour_by`` off the wire: a key's name, or a grouping dict."""
    if not raw:
        return None
    if isinstance(raw, dict):
        return FactorVariable.from_dict(raw)
    return str(raw)


@dataclass
class CustomPlot:
    """
    The user's plot type (a ``plot_`` function) that a
    :attr:`PlotKind.CUSTOM` layer draws with (``.claude/plan-plot-types-first-class.md``).
    The function is named, not stored: it is found by name in the project's
    discovered functions (``lib.plot_x`` for a library's), the same identity a
    ``Code:<fn>`` variant axis uses.

    Its data parameters are the layer's slots (``slots.slots_of``), all
    equal: none is "the plotted measure". ``options`` is ``{parameter:
    value}`` for the options the user changed; an option not named here takes
    the function's own default.
    """

    function: str = ""
    #: ``for_each``'s ``as_table`` for this call: ``True`` passes every
    #: variable input as a table with its schema-key columns, ``False`` passes
    #: the bare values, and a list names the parameters that get a table.
    as_table: bool | list[str] = True
    #: The ``plot_`` node (placement-qualified id) a figure-level function
    #: reads its inputs from; empty for a plot type, whose inputs are slots.
    node: str = ""
    #: The options the user set, by parameter name. JSON scalars only; read
    #: against the function as it is today by ``custom.option_values``.
    options: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "function": self.function,
            "node": self.node,
            "as_table": (
                list(self.as_table) if isinstance(self.as_table, list) else bool(self.as_table)
            ),
            "options": dict(self.options),
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "CustomPlot":
        if raw.get("inputs"):
            raise LegacySpecError(
                "custom.inputs is gone: a plot_ function's data parameters are "
                "the layer's slots. " + OLD_SHAPE_ADVICE
            )
        as_table = raw.get("as_table", True)
        return cls(
            function=str(raw.get("function") or ""),
            as_table=[str(p) for p in as_table] if isinstance(as_table, list) else bool(as_table),
            node=str(raw.get("node") or ""),
            options={
                str(name): value
                for name, value in (raw.get("options") or {}).items()
                if value is None or isinstance(value, (bool, int, float, str))
            },
        )


@dataclass(frozen=True)
class Alias:
    """What one thing reads as in a figure: its own name, and its levels'.

    The same shape as one ``[aliases.<thing>]`` entry of the project config,
    whose grammar ``scifor.project.aliases`` owns; a plot's own entries
    (``PlotSpec.aliases``) override the project's. ``name``
    renames the thing where the figure says what it IS (axis and legend
    titles); ``levels`` maps a level's TEXT (``"01"`` stays ``"01"``) to what
    it reads as, wherever it appears. Display only — see
    docs/claude/plot-text-and-labels.md.
    """

    name: str | None = None
    levels: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict:
        raw: dict[str, Any] = {}
        if self.name is not None:
            raw["name"] = self.name
        if self.levels:
            raw["levels"] = dict(self.levels)
        return raw

    @classmethod
    def from_dict(cls, raw: "dict | Alias | None") -> "Alias":
        if isinstance(raw, Alias):
            return raw
        raw = raw or {}
        name = raw.get("name")
        return cls(
            name=None if name is None else str(name),
            levels={str(level): str(alias) for level, alias in (raw.get("levels") or {}).items()},
        )


@dataclass(frozen=True)
class TextSizes:
    """Point sizes of the figure's text, one per element.

    ONE dial and fixed proportions (user, 2026-10-14): every element is drawn
    at ``reference x its ratio``, clamped into that element's floor/ceiling.
    ``base`` is the reference: ``None`` = AUTO (``scistackplot.text.autosize``
    searches it), a number fixes it (no clamping). The ratios, floors and
    ceilings are the user's INTENT and are stored here; the drawn sizes are
    derived per layout and never written back. An element given its own pt
    size here is FIXED: outside the scaling, and a PIN — automatic fitting
    (tick labels, brackets, the legend) may rotate, wrap, thin or move it but
    never shrinks it. ``scistackplot.text.textsize`` is the one reader
    (docs/claude/plot-text-and-labels.md).
    """

    #: The reference size. ``None`` = AUTO: the largest reference at which the
    #: figure lays out cleanly (``scistackplot.text.autosize`` decides it per
    #: figure and size). A number fixes it. The plotly preview uses the same
    #: numbers as px.
    base: float | None = None
    #: Where the figure is going, which picks the default bands: ``"print"``
    #: (a journal page) or ``"slide"``. The values are :data:`TEXT_TARGETS`;
    #: the bands are ``textsize.BANDS``.
    target: str = "print"
    #: The figure title (``suptitle``, a heatmap's axes title).
    title: float | None = None
    #: The x axis title, including the one shared under several columns.
    x_label: float | None = None
    #: The y axis title, and a faceted panel's y title (its facet levels).
    y_label: float | None = None
    x_ticks: float | None = None
    y_ticks: float | None = None
    #: The label rows under a nested x axis (brackets).
    groups: float | None = None
    #: Legend entries.
    legend: float | None = None
    #: The legend title. Unset, it keeps its ratio to the entries wherever
    #: they end up, including after the legend fit shrank them.
    legend_title: float | None = None
    #: A difference bar's label ("*").
    differences: float | None = None
    #: ``{element: ratio}`` over the reference, overriding
    #: ``textsize.DEFAULT_TEXT_RATIOS`` (the one table) for those elements.
    ratios: dict[str, float] = field(default_factory=dict)
    #: ``{element: pt}``: an element's own floor / ceiling, overriding the
    #: default (the target's band x the element's ratio). Auto only: a fixed
    #: ``base`` is drawn as typed.
    floors: dict[str, float] = field(default_factory=dict)
    ceilings: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.target not in TEXT_TARGETS:
            raise ValueError(
                f"text target {self.target!r} is not one of {', '.join(TEXT_TARGETS)}"
            )
        elements = set(TEXT_ELEMENTS)
        for name in ("ratios", "floors", "ceilings"):
            table = getattr(self, name)
            unknown = sorted(set(table) - elements)
            if unknown:
                raise ValueError(
                    f"text {name}: {', '.join(map(repr, unknown))} is not a text element "
                    f"({', '.join(TEXT_ELEMENTS)})"
                )
            bad = sorted(k for k, v in table.items() if not (isinstance(v, (int, float)) and v > 0))
            if bad:
                raise ValueError(f"text {name}: {', '.join(bad)} must be a positive number")
        crossed = sorted(
            e for e in set(self.floors) & set(self.ceilings) if self.floors[e] > self.ceilings[e]
        )
        if crossed:
            raise ValueError(f"text floors above ceilings for {', '.join(crossed)}")

    def __hash__(self) -> int:
        # The dict fields are unhashable; the autosize memo keys on the text.
        return hash(
            tuple(
                tuple(sorted(value.items())) if isinstance(value, dict) else value
                for value in (getattr(self, f) for f in self.__dataclass_fields__)
            )
        )


#: Where a figure's text is sized for (``TextSizes.target``). The one list:
#: ``textsize.BANDS`` has a band per entry (a test pins that), and the GUI
#: toggle is built from ``layout.meta.text_sizes.targets``.
TEXT_TARGETS: tuple[str, ...] = ("print", "slide")

#: The sized elements: the ``TextSizes`` fields that are a size. The ONE list
#: (``textsize.DEFAULT_TEXT_RATIOS`` has a ratio per entry; a test pins that).
TEXT_ELEMENTS: tuple[str, ...] = (
    "title",
    "x_label",
    "y_label",
    "x_ticks",
    "y_ticks",
    "groups",
    "legend",
    "legend_title",
    "differences",
)


@dataclass(frozen=True)
class StyleOptions:
    palette: str | None = None
    #: Inches — the SAVED figure and the generated code. The interactive preview
    #: fills its pane and does not read these (see docs/claude/figure-size.md).
    width: float = 8.0
    height: float = 6.0
    #: Every text size, per element. See :class:`TextSizes`.
    text: TextSizes = field(default_factory=TextSizes)
    log_x: bool = False
    log_y: bool = False
    title: str | None = None
    x_label: str | None = None
    y_label: str | None = None
    # Marker size, line/sample weights, opacity and the marks' colour are
    # each LAYER's (`Layer`), not the figure's.
    #: Hide the labels of an x layer that is also the colour layer while the
    #: legend lists the same levels in the same colours (tick labels or a
    #: bracket row). Opt-in (user, 2026-09-23): the ticks and brackets stay.
    hide_legend_ticks: bool = False
    #: The x tick labels' settings, fixed by the user; None = fitted
    #: (``ticklabels.fit_labels``). Rotation in degrees (0 / 45 / 90),
    #: ``tick_every`` = show every k-th label (1 = all). A fixed value is kept
    #: even where it overlaps; the fit then reports that it does. The tick
    #: FONT pin is ``text.x_ticks``.
    tick_rotation: int | None = None
    tick_every: int | None = None
    #: Which panels of a faceted grid draw their y title (the facet values):
    #: ``"every_panel"`` or ``"first_column"`` (nothing directly to the left,
    #: the tick numbers' rule). A panel's own ``PanelOverride.y_label_hidden``
    #: beats it. ``panels.Y_TITLES`` lists the values.
    y_titles: str = Y_TITLES_EVERY_PANEL
    #: The "Not plotted" footnote under the figure ("3 of 120 values not
    #: plotted (2 no value, 1 no record)", ``omissions.OmissionReport.sentence``).
    #: Off by default (user, 2026-11-01); the preview and the saved image draw
    #: it. Inert when nothing is left out.
    not_plotted_note: bool = False
    #: Where the legend goes (``reduce.legendplace.LEGEND_PLACES``):
    #: ``"auto"`` (right, below when it cannot fit), a side, above / below,
    #: or a corner inside one panel's axes.
    legend: str = LEGEND_AUTO
    #: The panel a corner legend is drawn in: its facet values as text
    #: (``PanelOverride.match``'s shape). Empty = the first panel. Read
    #: only for a corner place (``legendplace.legend_panel_index``).
    legend_panel: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict | None) -> "StyleOptions":
        """Strict, like :meth:`PlotSpec.from_dict`: an unknown key raises
        (``restore_spec`` is the tolerant reader)."""
        raw = dict(raw or {})
        text = raw.pop("text", None) or {}
        panel = raw.pop("legend_panel", None) or {}
        return cls(
            **raw,
            text=TextSizes(**text),
            legend_panel={str(name): str(value) for name, value in panel.items()},
        )


@dataclass(frozen=True)
class PlotSpec:
    """
    A complete, serializable plot description: a name, a list of
    :class:`Layer`\\ s, and the settings of the whole figure.

    What is plotted is ``layers`` and nothing else: there is no "plot's
    variable". Each layer is a plot type and one Variable Variant per slot
    (:class:`Slot`); everything a layer draws with (colour, weights, the kind's
    options, its statistics) is the layer's. What remains here applies to the
    whole figure: the plot level, roles, axes, panels, text, size, filters.
    """

    #: The plot's own name, unique in the project once saved
    #: (``scistackplotdb.saved.unique_plot_name``). None until the user names
    #: or saves it; :meth:`display_name` is what an unnamed plot reads as.
    name: str | None = None
    #: What is drawn, in order. Layer names are unique; layers of one figure
    #: share a stack group (``slots.group_problem``).
    layers: list[Layer] = field(default_factory=list)
    roles: dict[str, Role] = field(default_factory=dict)
    #: Order of the ``GROUP`` factors, **innermost first**: the first entry is
    #: the mark's own identity, each later one wraps around it. What that
    #: means per kind — nested x ticks, a series id, the spaghetti lines — is
    #: ``roles.tick_layers`` / ``roles.series_layers``' business.
    #:
    #: Membership is the roles dict (who holds ``Role.GROUP``); this is only
    #: the order, so assigning a role can never produce an invalid spec — a
    #: name here that no longer holds GROUP is ignored, and a GROUP-holder
    #: missing from here is placed by the data's own nesting.
    #: :meth:`ordered_groups` is the one place those two are reconciled.
    groups: list[str] = field(default_factory=list)
    #: "Colour by": the key whose levels paint every layer's marks, or None.
    #: Set, it replaces each layer's own colour (``Layer.colour`` goes
    #: dormant); ``validate`` refuses a name that is not a grouping layer.
    color: str | None = None
    #: Whether the project's figure hooks finish this figure (`scidb.figure_hooks`,
    #: `[[figure_hooks]]` in scistack.toml). Off for one figure only; a
    #: pipeline function opts out with `plot_x.figure_hooks = False`.
    hooks: bool = True
    #: Whether an x level this figure has no data for keeps its (empty) tick.
    #: "Missing" means present in the plot's FILTERED data but absent from
    #: this figure — a subject's figure without session 2 under a fan-out —
    #: never a level a filter removed. ``reduce._x_axis_levels`` is the one
    #: reader; ``ResolvedPlot.missing_x`` lists the levels either way.
    #: OFF unless a script asks (user, 2026-12-15): a key nested inside a
    #: figure key (each movement belongs to one group) made every figure
    #: "miss" the other figures' levels, 108 ticks for 4 bars. Plot Studio
    #: has no control for it for now.
    show_missing_levels: bool = False
    #: How datetimes holding several zones share the figure (user, 2026-10-22):
    #: ``"local"`` puts each value at its own wall clock; a zone label
    #: (``"UTC"``, ``"Europe/Berlin"``, ``"+02:00"``) converts every aware
    #: value to it. Owner: ``scistackplot.reduce.temporal``. Inert without datetimes.
    time_zone: str = "local"
    facet: FacetOptions = field(default_factory=FacetOptions)
    #: What the y axis spans, and what separates spans. See :class:`YAxis`.
    y_axis: YAxis = field(default_factory=YAxis)
    style: StyleOptions = field(default_factory=StyleOptions)
    #: What this plot's factors, levels and measures read as: ``{thing:
    #: Alias(name, levels)}``, the same shape as the project config's
    #: ``[aliases]``, which these override field by field (a ``""`` shows the
    #: raw text). Display only, and plan-irrelevant: an edit re-renders and
    #: never re-reduces. ``aliases.display_text`` is the one reader.
    aliases: dict[str, Alias] = field(default_factory=dict)
    #: What colour a key's level is painted in under "Colour by": ``{key:
    #: {level text: colour text}}``, the shape of the project config's
    #: ``[colors.<key>]``, which these override level by level (a ``""``
    #: paints the palette's colour). A layer's own colour is ``Layer.colour``,
    #: never an entry here. ``colors.mark_colors`` is the one reader.
    colors: dict[str, dict[str, str]] = field(default_factory=dict)
    #: One faceted panel's own y limits and y title, over the figure's. Named
    #: by the panel's facet values as text, so an override applies to that
    #: panel in every ITERATE figure. One that matches no drawn panel is kept
    #: and does nothing. ``panels.override_for`` is the one matcher
    #: (docs/claude/per-panel-overrides.md).
    panel_overrides: list[PanelOverride] = field(default_factory=list)
    #: Bars joining two ticks of one panel, labelled ("*"): a statistical
    #: test's result. Named by the panel's ITERATE + FACET values and the two
    #: ticks' x-layer values, all as text, so a bar belongs to one figure's
    #: panel. One that resolves nowhere is kept and does nothing.
    #: ``diffbars`` is the one owner (.claude/plan-difference-bars.md).
    difference_bars: list[DifferenceBar] = field(default_factory=list)
    #: Which statistical results the figure draws (brackets, per-panel omnibus
    #: lines, a caption). Display only: the REQUEST, never the numbers. The
    #: facts come from a layer above through `diffbars.with_derived`.
    stat_marks: StatMarks = field(default_factory=StatMarks)
    #: Facts handed in for ONE resolve (`diffbars.with_derived`): panel notes
    #: and the caption. Never stored: callers save the spec they started from.
    #: `to_dict` writes it only when set, so a request payload can carry it.
    derived: Derived | None = None
    filters: list[Filter] = field(default_factory=list)
    #: Which schema locations to draw. Written by the schema location picker,
    #: which REPLACED the flat per-key pickers — see :class:`LocationFilter` for
    #: why a set of ``Filter``s cannot express the same selection.
    location_filter: LocationFilter = field(default_factory=LocationFilter)
    #: Variables joined in as FACTORS rather than plotted — a subject-level
    #: ``Condition`` holding stim/sham, say, or one column of a wide
    #: demographics table. They classify as CATEGORICAL and take a role like
    #: any other factor.
    factor_variables: list[FactorVariable] = field(default_factory=list)
    #: The PROJECT's derived keys this plot uses, by name
    #: (``scidb.store.derived_keys`` owns every definition; the Derived keys
    #: window edits them). A key not named here does nothing to the plot: it
    #: is in the key board's "Not used" row. ``sources.base.spec_in_use`` is
    #: the one place the names become definitions (``model.derived.in_use``).
    uses: list[str] = field(default_factory=list)
    #: Keys of the DATA (a schema key, a joined variable, the table's
    #: columns) the plot sets aside: the key board's "Not used" row. Such a
    #: key splits nothing, so it is averaged in every layer; the move that
    #: puts it there (``model.board.set_aside``) writes that into every
    #: layer's set, and this list only says its chip is shown under "Not
    #: used" instead of under each layer's "Averaged together". A name here
    #: that a layer splits by after all is shown where it is drawn.
    set_aside: list[str] = field(default_factory=list)
    #: Definitions written INTO the spec: ``{key name: DerivedKey}``. A
    #: script's own, and what ``spec_in_use`` fills from :attr:`uses` for the
    #: engine and the exported code to read. Plot Studio never stores one.
    #: ``reduce.derived_keys`` is the one owner of what a definition does.
    derived_keys: dict[str, DerivedKey] = field(default_factory=dict)
    #: Pairs of keys that must AGREE: ``[("MuscleSide", "side")]`` keeps a row
    #: only where its ``MuscleSide`` is its ``side``. This is the filter no
    #: set of :class:`Filter`\ s can state (each holds one include-list per
    #: column, so together they are a cross product): with a struct of sided
    #: muscles (LHAM, RHAM, ...) recorded per gait cycle, ``derived_keys``
    #: reads ``Muscle`` and ``MuscleSide`` from the field names, the cycle's
    #: ``side`` is a joined factor, and this pair keeps LHAM on L cycles and
    #: RHAM on R cycles: one HAM figure, an L line and an R line.
    #: A row missing either key is kept (another layer's rows have no
    #: ``MuscleSide`` to disagree with). A third element ``"ne"``
    #: (:data:`KEY_MATCH_DIFFER`) keeps the rows where the two DIFFER
    #: (each muscle on the other leg's cycles). Several entries mean AND.
    #: ``reduction.MatchKeys`` is the owner.
    key_matches: list[tuple[str, ...]] = field(default_factory=list)
    #: "One figure per …": the schema key whose locations each get a figure,
    #: :data:`WHOLE_DATASET` for one figure of everything, or None for the
    #: per-factor roles alone.
    #:
    #: When set, ``roles.figure_level_roles`` derives a role for every schema
    #: key the spec's ``roles`` leaves unset: keys at or above the level are
    #: ITERATE; keys below it are drawn INSIDE the figure (docs/claude/
    #: plot-studio-vs-ggplot2.md, decisions 1, 5, 11). An explicit role in
    #: ``roles`` always wins (the Advanced override).
    figure_level: str | None = None
    #: "One mark per …" for every layer that names no level of its own
    #: (``Layer.level`` None): the schema key each mark stands for. Keys
    #: below it are averaged. None = each plot type's default (a 1-D variable
    #: one line per record; a value per record the outermost key inside the
    #: figure). ``model.levels`` is the owner (levels-first plan, L1).
    mark_level: str | None = None
    #: This plot's own order of the schema keys, outermost first, or empty
    #: for the dataset's. Levels sort keys by this order, so it is how a
    #: crossed key is put on top: with keys [subject, task, trial], the order
    #: [task, subject] makes "one figure per task" hold every subject (user
    #: decision L4, 2026-12-12: this replaces the per-key roles of Factors).
    #: Keys it does not name follow in the dataset's order; a name the data
    #: lacks is ignored. ``model.levels.ordered_keys`` is the one rule,
    #: ``reduce.layers.reorder_keys`` applies it to a plot's table.
    key_order: list[str] = field(default_factory=list)
    #: The keys that make the FIGURES, as a set: one figure per combination
    #: of their levels ("Separate figures" on Plot Studio's key board). None
    #: = not said: ``figure_level`` and ``key_order`` say it, as before.
    #: ``[]`` is one figure for the whole dataset.
    #:
    #: THE owner of "which keys make figures" when set: ``figure_level`` and
    #: ``key_order`` are then DERIVED from it, here at construction
    #: (``partition.figure_nesting``), so every reader of those two fields
    #: sees the set without knowing it exists. A level is a cut in an order,
    #: so "one figure per joint" used to mean re-ordering the keys, which
    #: took other keys out of the figures (scistack-debug.log 2026-12-14);
    #: a set names its keys and touches no other.
    #: Plan ``.claude/plan-plot-studio-key-board.md``, stage 1.
    figure_by: list[str] | None = None

    def __post_init__(self) -> None:
        if self.figure_by is None:
            return
        from .partition import figure_nesting

        order, level = figure_nesting(self.figure_by, self.key_order)
        if self.figure_level not in (None, level):
            Log.warn(
                "[figure_by] figures per %s, but figure_level says %r: the set wins (level %r)",
                list(self.figure_by), self.figure_level, level, layer="scistackplot",
            )
        object.__setattr__(self, "figure_by", list(dict.fromkeys(self.figure_by)))
        object.__setattr__(self, "key_order", order)
        object.__setattr__(self, "figure_level", level)

    # ---- convenience accessors ------------------------------------------

    @classmethod
    def empty(cls) -> "PlotSpec":
        """A figure with no data in it: Plot Studio's blank state, and the
        state every plot starts from (opening on a variable is "empty + add
        one layer").

        Every other setting a caller puts on an empty spec (colours, aliases,
        y limits, the plot level) is kept and stays DORMANT until data it
        names is added back.
        """
        return cls()

    @classmethod
    def of(
        cls,
        variable: str,
        kind: "PlotKind | str" = None,
        *,
        x: str | None = None,
        variant: dict[str, str] | None = None,
        x_variant: dict[str, str] | None = None,
        **settings: Any,
    ) -> "PlotSpec":
        """A plot of ONE layer, for the common case in code:
        ``PlotSpec.of("Force", "box", roles={"subject": Role.COLLAPSE})`` or
        ``PlotSpec.of("Height", "scatter", x="Mass")``.

        ``settings`` are routed by name: a :class:`Layer` field (``aggregate``,
        ``histogram``, ``colour``, ``show_sample`` …) goes on the layer, a
        whole-plot field (``roles``, ``filters``, ``style`` …) on the plot;
        ``layer_name`` names the layer (default: the rule the GUI uses,
        ``"Height vs Mass"``). No kind: a point per tick, or a scatter with
        an ``x``. Anything else is refused by name.
        """
        from dataclasses import fields as _fields

        from .slots import X_SLOT, Y_SLOT, VALUE_SLOT, XY_KINDS

        if kind is None:
            kind = PlotKind.SCATTER if x is not None else PlotKind.POINT
        kind = PlotKind(kind)
        if kind is PlotKind.CUSTOM:
            # Its slots are the plot type's data parameters, which only its
            # signature names: a `value` slot here would never render
            # (`export.custom` binds slots to parameters by name).
            raise ValueError(
                f"A plot type's slots are its data parameters: build it as "
                f"PlotSpec(layers=[Layer({variable!r}, PlotKind.CUSTOM, "
                f"{{'<parameter>': Slot({variable!r})}}, custom=CustomPlot(...))])."
            )
        y_slot = Slot(variable, variant=dict(variant or {}))
        if kind in XY_KINDS:
            if x is None:
                raise ValueError(f"A {kind.label} plots {variable} against another variable: pass x=.")
            slots = {X_SLOT: Slot(x, variant=dict(x_variant or {})), Y_SLOT: y_slot}
            default_name = f"{variable} vs {x}"
        else:
            if x is not None:
                raise ValueError(f"A {kind.label} draws one variable; x={x!r} is for an x–y type.")
            slots = {VALUE_SLOT: y_slot}
            default_name = variable
        layer_fields = {f.name for f in _fields(Layer)} - {"name", "kind", "slots"}
        plot_fields = {f.name for f in _fields(cls)} - {"layers"}
        on_layer = {k: v for k, v in settings.items() if k in layer_fields}
        on_plot = {k: v for k, v in settings.items() if k in plot_fields}
        unknown = sorted(set(settings) - layer_fields - plot_fields - {"layer_name"})
        if unknown:
            raise TypeError(f"PlotSpec.of: unknown setting(s) {unknown}.")
        layer = Layer(
            name=settings.get("layer_name") or default_name,
            kind=kind,
            slots=slots,
            **on_layer,
        )
        return cls(layers=[layer], **on_plot)

    def with_settings(self, **settings: Any) -> "PlotSpec":
        """This plot with ``settings`` applied, routed by name like
        :meth:`of`: a whole-plot field replaces the plot's, a :class:`Layer`
        field is set on EVERY layer (as a preset's layer template is). A
        ``kind`` that needs other slots than a layer has is refused for that
        layer by name, never guessed."""
        from dataclasses import fields as _fields

        from .slots import slots_of

        layer_fields = {f.name for f in _fields(Layer)} - {"name", "slots"}
        plot_fields = {f.name for f in _fields(type(self))} - {"layers"}
        unknown = sorted(set(settings) - layer_fields - plot_fields)
        if unknown:
            raise TypeError(f"with_settings: unknown setting(s) {unknown}.")
        on_layer = {k: v for k, v in settings.items() if k in layer_fields}
        if "kind" in on_layer:
            on_layer["kind"] = PlotKind(on_layer["kind"])
        layers = []
        for layer in self.layers:
            changed = replace(layer, **on_layer) if on_layer else layer
            kind = changed.kind
            if kind is not layer.kind and kind is not PlotKind.CUSTOM:
                wanted = set(slots_of(kind))
                if wanted != set(layer.slots):
                    raise ValueError(
                        f"Layer {layer.name!r} has slots {sorted(layer.slots)}; a "
                        f"{kind} needs {sorted(wanted)}. Change its slots with its kind."
                    )
            layers.append(changed)
        on_plot = {k: v for k, v in settings.items() if k in plot_fields}
        return replace(self, layers=layers, **on_plot)

    @property
    def is_empty(self) -> bool:
        """No layer is plotted: there is none, or every one is hidden or has
        no variable yet (``slots.shown_layers``, the one reader of both).
        ``resolve`` draws nothing and ``capabilities`` reports an empty
        control surface; neither validates. Asked of the plot as written too
        (the GUI's load, before compiling), so a plot whose only layer was
        just added loads nothing instead of failing to."""
        from .slots import shown_layers

        return not shown_layers(self.layers)

    def display_name(self) -> str:
        """What the plot reads as: its own name, else its layer names joined
        with " + " (user, 2026-12-09), else "Empty plot"."""
        if self.name:
            return self.name
        if self.layers:
            return " + ".join(layer.name for layer in self.layers)
        return "Empty plot"

    def layer(self, name: str) -> Layer:
        """The layer called ``name`` (``KeyError`` naming the layers when none is)."""
        for layer in self.layers:
            if layer.name == name:
                return layer
        raise KeyError(
            f"No layer named {name!r}; this plot's layers are "
            f"{[layer.name for layer in self.layers]}."
        )

    def plotted_variables(self) -> list[str]:
        """Every variable any slot of any layer draws, each once, in layer
        then slot order: the union a source has to load."""
        names: list[str] = []
        for layer in self.layers:
            for variable in layer.variables:
                if variable not in names:
                    names.append(variable)
        return names

    def ordered_groups(
        self,
        roles: dict[str, Role] | None = None,
        depths: dict[str, int] | None = None,
    ) -> list[str]:
        """The grouping layers, innermost first.

        Reconciles two sources that are edited independently — which factors
        hold ``Role.GROUP`` (moving a factor between the panes) and what order
        they nest in (a list the user reorders). Names that no longer hold
        GROUP are dropped, and GROUP-holders the order never mentioned are
        placed after the ones it did, so neither widget can put the spec in a
        state the other rejects.

        ``roles`` defaults to the spec's own; pass completed roles when the
        table may have defaulted some.

        ``depths`` (``LongTable.factor_depths``) places the holders this spec
        never ordered by the data's own nesting: **deeper keys inside
        shallower**, which in an innermost-first list means deeper first — a
        subject-level ``InterventionGroup`` wraps the sessions rather than the
        other way round. A key derived from another carries a depth just above its source's
        (``reduce.derived_keys``), so it lands outside it.
        A factor with no depth (the ``Layer`` factor) is not in the hierarchy
        at all; it goes innermost.

        An explicit :attr:`groups` always wins: depth is where to *start*, not
        an order the user cannot override.
        """
        holders = [
            name
            for name, role in (roles if roles is not None else self.roles).items()
            if role is Role.GROUP
        ]

        def depth_rank(depth: int | None) -> tuple[int, int]:
            """Innermost-first rank. ``None`` (not in the hierarchy) sorts
            first — innermost; then deeper before shallower. Mirrored by
            `depthRank` in `scistack-gui/frontend/.../xLayers.ts`."""
            return (0, 0) if depth is None else (1, -depth)

        ordered = [name for name in self.groups if name in holders]
        rest = [name for name in holders if name not in ordered]
        if depths:
            # Stable: equal depths (a schema key and a factor variable recorded
            # at the same level) keep declaration order rather than swapping on
            # a dict rebuild.
            rest.sort(key=lambda name: depth_rank(depths.get(name)))
        ordered.extend(rest)
        return _with_layers_placed(list(self.key_order), list(self.groups), ordered)

    def factors_with_role(self, role: Role) -> list[str]:
        """Factors carrying ``role``, in the spec's declared order."""
        return [name for name, r in self.roles.items() if r == role]

    def first_with_role(self, role: Role) -> str | None:
        found = self.factors_with_role(role)
        return found[0] if found else None

    @property
    def iterate_factors(self) -> list[str]:
        return self.factors_with_role(Role.ITERATE)

    @property
    def collapse_factors(self) -> list[str]:
        """Factors averaged away, in the spec's declared order — NOT the
        collapse order, which is ``roles.collapse_order``'s to decide."""
        return self.factors_with_role(Role.COLLAPSE)

    def with_roles(self, **roles: Role) -> "PlotSpec":
        """Return a copy with role assignments merged in (for tests/GUI edits)."""
        merged = dict(self.roles)
        merged.update(roles)
        return replace(self, roles=merged)

    # ---- serialization ---------------------------------------------------

    def to_dict(self) -> dict:
        raw: dict[str, Any] = {
            "name": self.name,
            "layers": [layer.to_dict() for layer in self.layers],
            "roles": {k: str(v) for k, v in self.roles.items()},
            "groups": list(self.groups),
            "color": self.color,
            "hooks": self.hooks,
            "show_missing_levels": self.show_missing_levels,
            "time_zone": self.time_zone,
            "facet": {
                "n_rows": self.facet.n_rows,
                "n_cols": self.facet.n_cols,
                "share_x": self.facet.share_x,
                "rows": [_matcher_to_dict(m) for m in self.facet.rows],
                "cols": [_matcher_to_dict(m) for m in self.facet.cols],
            },
            "y_axis": self.y_axis.to_dict(),
            "style": asdict(self.style),
            "aliases": {thing: alias.to_dict() for thing, alias in self.aliases.items()},
            "colors": {thing: dict(levels) for thing, levels in self.colors.items()},
            "panel_overrides": [o.to_dict() for o in self.panel_overrides],
            "difference_bars": [b.to_dict() for b in self.difference_bars],
            "stat_marks": self.stat_marks.to_dict(),
            "filters": [asdict(f) for f in self.filters],
            "location_filter": self.location_filter.to_dict(),
            "factor_variables": [f.to_dict() for f in self.factor_variables],
            "uses": list(self.uses),
            "set_aside": list(self.set_aside),
            "derived_keys": {name: key.to_dict() for name, key in self.derived_keys.items()},
            "key_matches": [list(pair) for pair in self.key_matches] or None,
            "figure_level": self.figure_level,
            "mark_level": self.mark_level,
            "key_order": list(self.key_order) or None,
            # [] is a statement (one figure of everything); None is absent.
            "figure_by": None if self.figure_by is None else list(self.figure_by),
        }
        # Only a spec handed facts for one resolve (`diffbars.with_derived`)
        # carries them: the request payload is how they reach the resolve.
        if self.derived is not None:
            raw["derived"] = self.derived.to_dict()
        # Written only when set, so a plain spec reads plainly.
        # Unset text tables are absent, as unset sizes are (null-dropped), so a
        # panel that clears its last ratio matches the saved spec again.
        text = raw["style"]["text"]
        for name in ("ratios", "floors", "ceilings"):
            if not text.get(name):
                text.pop(name, None)
        # TOML has no null; drop empty optionals so a round trip is stable.
        return _drop_nulls(raw)

    @classmethod
    def from_dict(cls, raw: dict) -> "PlotSpec":
        _refuse_legacy_spec(raw)
        # Combines and per-variable column keys became derived keys
        # (2026-12-12). Beta, no migration: a stored one is not read.
        dropped = [name for name in ("level_groups", "column_keys") if raw.get(name)]
        if dropped:
            Log.warn(
                "[derived_keys] this plot stores %s, which became derived keys: not read. "
                "Declare them again under Derived keys.", " and ".join(dropped), layer="scistackplot",
            )
        layers = [Layer.from_dict(entry) for entry in (raw.get("layers") or [])]
        names = [layer.name for layer in layers]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(
                f"Layer names must be unique within a plot; {duplicates} appear "
                f"more than once."
            )
        return cls(
            name=raw.get("name") or None,
            layers=layers,
            roles={k: Role(v) for k, v in (raw.get("roles") or {}).items()},
            groups=list(raw.get("groups") or []),
            color=raw.get("color"),
            hooks=bool(raw.get("hooks", True)),
            show_missing_levels=bool(raw.get("show_missing_levels", False)),
            time_zone=str(raw.get("time_zone") or "local"),
            facet=_facet_from_dict(raw.get("facet") or {}),
            y_axis=YAxis.from_dict(raw.get("y_axis") or {}),
            style=StyleOptions.from_dict(raw.get("style")),
            aliases={
                str(thing): Alias.from_dict(entry)
                for thing, entry in (raw.get("aliases") or {}).items()
            },
            colors={
                str(thing): {str(level): str(colour) for level, colour in (entry or {}).items()}
                for thing, entry in (raw.get("colors") or {}).items()
            },
            panel_overrides=[
                PanelOverride.from_dict(o) for o in (raw.get("panel_overrides") or [])
            ],
            difference_bars=[
                DifferenceBar.from_dict(b) for b in (raw.get("difference_bars") or [])
            ],
            stat_marks=StatMarks.from_dict(raw.get("stat_marks")),
            derived=Derived.from_dict(raw["derived"]) if raw.get("derived") else None,
            filters=[Filter(**f) for f in (raw.get("filters") or [])],
            location_filter=LocationFilter.from_dict(raw.get("location_filter") or {}),
            factor_variables=[
                _factor_variable_from_raw(f)
                for f in (raw.get("factor_variables") or [])
            ],
            uses=list(dict.fromkeys(str(name) for name in (raw.get("uses") or []))),
            set_aside=list(dict.fromkeys(str(name) for name in (raw.get("set_aside") or []))),
            derived_keys={
                str(name): DerivedKey.from_dict(definition)
                for name, definition in (raw.get("derived_keys") or {}).items()
            },
            figure_level=raw.get("figure_level"),
            mark_level=raw.get("mark_level") or None,
            key_order=[str(key) for key in (raw.get("key_order") or [])],
            figure_by=None if raw.get("figure_by") is None else [str(key) for key in raw["figure_by"]],
            key_matches=[key_match(pair) for pair in (raw.get("key_matches") or [])],
        )

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> "PlotSpec":
        return cls.from_dict(json.loads(text))

    def to_toml(self) -> str:
        try:
            import tomli_w
        except ImportError as exc:  # pragma: no cover - environment dependent
            raise ImportError(
                "Writing a PlotSpec as TOML needs 'tomli-w' "
                "(pip install scistackplot[dev]). PlotSpec.to_json() is "
                "always available."
            ) from exc
        return tomli_w.dumps(self.to_dict())

    @classmethod
    def from_toml(cls, text: str) -> "PlotSpec":
        try:
            import tomllib
        except ImportError:  # pragma: no cover - Python 3.10
            try:
                import tomli as tomllib  # type: ignore[no-redef]
            except ImportError as exc:
                raise ImportError(
                    "Reading a PlotSpec from TOML needs Python 3.11+ "
                    "(tomllib) or the 'tomli' package."
                ) from exc
        return cls.from_dict(tomllib.loads(text))


class LegacySpecError(ValueError):
    """A stored spec this version no longer reads, refused rather than
    translated (beta: renames are clean breaks, feedback_beta_no_deprecation).

    Two vintages: the pre-2026-09-17 role vocabulary, and the pre-layers
    shape (2026-12-09: ``measures`` / ``variant_sets`` / ``x_measure`` /
    ``references`` / ``kind`` and the per-layer settings at the top level).
    """


#: What to do about a spec of the old shape (one sentence, shared by every
#: refusal so the advice cannot drift).
OLD_SHAPE_ADVICE = (
    "This plot was saved by an older Plot Studio, before plots were made of "
    "layers; re-create it (see docs/claude/plot-layers-and-slots.md)."
)

#: Top-level keys of the pre-layers spec (2026-12-09). Each is now a layer's,
#: or gone.
OLD_SHAPE_KEYS: tuple[str, ...] = (
    "measures",
    "variant_sets",
    "x_measure",
    "references",
    "where_check",
    "kind",
    "custom",
    "aggregate",
    "cell_statistic",
    "index_column",
    "show_sample",
    "join_sample",
    "sample_color",
    "sample_in_legend",
    "comparison",
    "histogram",
    "regression",
    "kde",
    "categorical",
    "bar",
    # Moved onto each layer 2026-12-10 (plan-plot-per-layer-reduction, D2:
    # refused, not migrated).
    "summary",
    "shade",
)
#: ``style`` keys that moved to the layer.
OLD_STYLE_KEYS: tuple[str, ...] = (
    "marker_size",
    "sample_weight",
    "line_weight",
    "alpha",
    "mark_color",
)


def refuse_old_shape(raw: dict) -> None:
    """Raise :class:`LegacySpecError` for a pre-layers spec dict (2026-12-09).
    The ONE rule, read by ``from_dict`` and by ``restore.restore_spec`` (which
    salvages everything else, the old role vocabulary included, but cannot
    turn a one-variable spec into layers: it is re-created)."""
    if not isinstance(raw, dict):
        return
    old_shape = [key for key in OLD_SHAPE_KEYS if key in raw]
    style = raw.get("style")
    old_style = [key for key in OLD_STYLE_KEYS if isinstance(style, dict) and key in style]
    if old_shape or old_style:
        found = old_shape + [f"style.{key}" for key in old_style]
        Log.warn("[spec] refused old shape fields=%s", found, layer=LAYER)
        raise LegacySpecError(f"{OLD_SHAPE_ADVICE} (Old fields: {', '.join(found)}.)")


def _refuse_legacy_spec(raw: dict) -> None:
    refuse_old_shape(raw)
    legacy_keys = [key for key in ("x_layers", "collapse_statistic") if key in raw]
    legacy_roles = {
        name: value
        for name, value in (raw.get("roles") or {}).items()
        if value in LEGACY_ROLE_VALUES
    }
    if not legacy_keys and not legacy_roles:
        return
    parts = []
    if legacy_roles:
        parts.append(
            "role(s) " + ", ".join(f"{n}={v!r}" for n, v in legacy_roles.items())
        )
    if legacy_keys:
        parts.append("key(s) " + ", ".join(repr(k) for k in legacy_keys))
    raise LegacySpecError(
        f"This plot spec uses the old role vocabulary ({'; '.join(parts)}), "
        f"which this version no longer reads. Roles are now 'group' (ordered "
        f"by 'groups', innermost first, one of them optionally 'color'), "
        f"'facet', 'iterate' and 'collapse'; 'collapse_statistic' is "
        f"'cell_statistic'. Re-express the figure in Plot Studio or edit the "
        f"spec by hand — see docs/claude/grouping-and-collapse.md."
    )



def grid_shape_for(
    n_panels: int, n_rows: int | None = None, n_cols: int | None = None
) -> tuple[int, int]:
    """
    The subplot grid for ``n_panels`` panels, given whatever the user pinned.

    One function, called from ``reduce`` and reported back to the GUI, so that
    "I said 2 columns, where did 3 rows come from?" has exactly one answer.
    Naming one dimension computes the other; naming neither falls back to a
    roughly square grid at most 4 wide, and a handful of panels stay in a single
    horizontal row.

    Placement may still grow the result (see ``reduce._assign_grid``) rather than
    let two panels share a cell.
    """
    count = max(1, int(n_panels))
    rows = int(n_rows) if n_rows and n_rows > 0 else None
    cols = int(n_cols) if n_cols and n_cols > 0 else None

    if rows and cols:
        return rows, cols
    if cols:
        return math.ceil(count / cols), cols
    if rows:
        return rows, math.ceil(count / rows)

    # Neither pinned: a 13-field struct wants a grid, 3 muscles want one row.
    auto_cols = min(4, math.ceil(math.sqrt(count))) if count > 3 else count
    auto_cols = max(1, auto_cols)
    return math.ceil(count / auto_cols), auto_cols


def _matcher_to_dict(matcher: Matcher) -> dict:
    return {"op": str(matcher.op), "value": matcher.value, "label": matcher.label}


def _facet_from_dict(raw: dict) -> FacetOptions:
    return FacetOptions(
        n_rows=raw.get("n_rows"),
        n_cols=raw.get("n_cols"),
        rows=[_matcher_from_dict(m) for m in (raw.get("rows") or [])],
        cols=[_matcher_from_dict(m) for m in (raw.get("cols") or [])],
        share_x=raw.get("share_x", True),
    )


def _matcher_from_dict(raw: dict) -> Matcher:
    return Matcher(
        op=MatchOp(raw.get("op", MatchOp.CONTAINS)),
        value=raw.get("value", ""),
        label=raw.get("label"),
    )


def _drop_nulls(obj: Any) -> Any:
    """Recursively drop None values so JSON and TOML round-trip identically."""
    if isinstance(obj, dict):
        return {k: _drop_nulls(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [_drop_nulls(v) for v in obj]
    return obj


def _optional_bool(value: Any) -> bool | None:
    """``join_sample`` as saved: absent (TOML has no null, so ``to_dict``
    drops the automatic setting) is None; anything else is its truth."""
    return None if value is None else bool(value)
