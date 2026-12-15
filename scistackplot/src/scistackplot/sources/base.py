"""
The ``DataSource`` protocol — the one seam that makes this package both
standalone and scistack-compatible.

``scistackplot`` ships CSV and DataFrame implementations; ``scistackplotdb``
ships the scidb one. The GUI talks only to this protocol and never learns which
implementation it has, so the same application serves a lone CSV file and a
full scidb project. Everything above this line is pure long-table logic.
"""

from __future__ import annotations

import threading
from dataclasses import replace
from typing import Any, Callable, Hashable, Protocol, runtime_checkable

from scistacklog import Log

from .dedup import SingleFlight
from ..text.framesize import format_extent, frame_extent
from ..model import partition
from ..model.spec import FactorVariable, PlotSpec
from ..model.table import LongTable

LAYER = "scistackplot"

#: Guards the lazy per-source attributes below. A plain ``getattr``-or-create is
#: not safe here: the server runs a thread per request and several arrive together
#: (see :mod:`scistackplot.sources.dedup`), so two threads could each build their own
#: ``SingleFlight`` and then let the builds race — defeating the deduplication
#: entirely, silently, and only under load.
_LAZY_LOCK = threading.Lock()

#: "No generation recorded yet" — distinct from a generation of None.
_UNSET = object()


def lazy_attr(obj: Any, name: str, factory: Callable[[], Any]) -> Any:
    """``obj.<name>``, created once by ``factory`` even under concurrency."""
    existing = getattr(obj, name, None)
    if existing is not None:
        return existing
    with _LAZY_LOCK:
        existing = getattr(obj, name, None)
        if existing is None:
            existing = factory()
            setattr(obj, name, existing)
        return existing


def with_grouping_labels(
    table: LongTable, factor_variables: "list[FactorVariable] | None"
) -> LongTable:
    """``table`` with every joined grouping column CALLED by its qualified
    name (``FactorInfo.label`` = ``FactorVariable.label``:
    ``SegmentedEMG.side``, not ``side``).

    THE one place a grouping column gets its display name, for every source
    (``get_table`` calls it on what ``_build_table`` returned). The factor's
    NAME stays the bare column, which is what roles, the key order, filters
    and the generated code hold; ``LongTable.display_of`` is what every
    sentence, caption, legend title, tooltip and rail control reads.
    A factor a source already labelled keeps its label."""
    wanted = {
        group.factor_name: group.label
        for group in (factor_variables or ())
        if group.label != group.factor_name
    }
    named = {
        f.name: wanted[f.name]
        for f in table.factors
        if f.name in wanted and not f.label
    }
    if not named:
        return table
    Log.debug("[key_names] %s: %s", table.name, named, layer=LAYER)
    return replace(
        table,
        factors=[replace(f, label=named[f.name]) if f.name in named else f for f in table.factors],
    )


class UnknownMeasureError(KeyError, ValueError):
    """A measure (or variable) the source does not have.

    Both a ``KeyError`` -- what every source raised before, and what the REST
    layer catches -- and a ``ValueError``, the typed error the rest of the
    stack translates into a message. A bare ``KeyError`` reached the GUI
    service as an untyped exception (integration suite, 2026-09-19). Same
    pattern as numpy's ``AxisError(ValueError, IndexError)``.
    """

    def __str__(self) -> str:  # KeyError quotes its message; say it plainly
        return str(self.args[0]) if self.args else ""


@runtime_checkable
class DataSource(Protocol):
    """Supplies long-format tables and the metadata needed to build controls."""

    def describe(self) -> dict:
        """
        Factors, measures and shapes — everything the GUI needs to render its
        controls before any data is fetched.
        """
        ...

    def get_table(
        self,
        measures: list[str],
        *,
        factor_variables: "list[FactorVariable] | None" = None,
    ) -> LongTable:
        """ONE variable's long-format table (``measures`` names exactly one)."""
        ...

    def layer_table(self, spec: "PlotSpec") -> LongTable:
        """A layered spec's drawn layers stacked into one table
        (``reduce.layers.build_layer_table``)."""
        ...

    def joinable_with(self, measure: str) -> list[str]:
        """
        Measures that can supply an x axis for ``measure``.

        Trivially "all the others" for a flat CSV. For scidb it is a real
        question — two variables can only share a plot if their schema levels
        can be joined — and answering it honestly keeps the GUI from offering
        combinations that cannot be built.
        """
        ...

    def stackable_with(self, measure: str) -> list[str]:
        """Measures that can be plotted as another series alongside ``measure``."""
        ...

    def groupable_with(self, measure: str) -> "list[FactorVariable]":
        """Groupings usable as a FACTOR for ``measure`` — a variable recorded at
        or above its schema level, or one column of such a variable, so each row
        gets exactly one value."""
        ...

    def groupable_report(self, measure: str) -> dict:
        """``{"offered": [...], "rejected": {label: reason}}``.

        The same offers with the refusals kept, for the GUI: a column a user can
        see in their spreadsheet and not in the Grouping list has to say why.

        The **expensive** form: everything at once. A source that can answer
        more cheaply in two steps also implements the pair below, and the
        grouping picker asks those instead.
        """
        ...

    def groupable_variables(self, measure: str) -> dict:
        """Which VARIABLES may group ``measure``, without reading any values.

        One entry per variable rather than per column, each carrying ``kind``
        (``"categorical"``/``"numeric"`` for a variable offerable whole, with
        its ready-made ``offer``; ``"columns"`` for a wide table whose columns
        are a separate question). The canvas half of the grouping picker.
        """
        ...

    def groupable_columns(self, measure: str, variable: str) -> dict:
        """Which COLUMNS of ``variable`` may group ``measure``.

        The click half: paid once per variable the user opens, not once per
        panel. Same ``{"offered", "rejected"}`` shape.
        """
        ...


#: How many built tables a source keeps. Small on purpose: the entries are whole
#: frames (millions of rows for a 1-D measure), and the access pattern they serve
#: is narrow — the panel asks for the SAME table over and over while the user
#: moves controls, and only changes which one when a variant row names another
#: variable. Four covers that with room to spare; a larger cache would mostly
#: hold frames nobody is going to ask for again.
TABLE_CACHE_ENTRIES = 8

#: "Not in the cache", for ONE read that both asks and takes. Request threads
#: share the cache and each insert evicts the oldest entry, so ``key in memo``
#: followed by ``memo[key]`` raised ``KeyError`` when another thread's insert
#: fell between the two (a 400 on /api/plot/resolve, 2026-12-12).
_EVICTED = object()
#: (Raised from 4 for layers, 2026-12-09: a three-layer plot holds three
#: variables' tables plus their stack. The stack copies no array: a 1-D
#: cell is an object reference, so it costs rows, not samples.)



class BaseSource:
    """Small shared implementation for sources backed by a single table.

    Also owns the built-table cache for *every* source, ``ScidbSource``
    included — see :meth:`get_table`.
    """

    name: str = "table"

    def _table(self) -> LongTable:  # pragma: no cover - overridden
        raise NotImplementedError

    def describe(self) -> dict:
        return self._table().describe()

    def project_keys(self) -> dict:
        """The derived keys the data's PROJECT declares, ``{name:
        model.derived.ProjectKey}``. A source with no project has none;
        ``ScidbSource`` reads the store. Read on every :meth:`spec_in_use`,
        so an edit in the Derived keys window shows on the next resolve."""
        return {}

    def spec_in_use(self, spec: "PlotSpec") -> "PlotSpec":
        """``spec`` with the project's keys it USES (``PlotSpec.uses``)
        written in as the definitions and joined variables the engine reads
        (``derived_keys``, ``factor_variables``). THE one place a plot meets
        its project's keys (``model.derived.in_use`` says which). What the
        spec already carries of its own wins by name (a script's).

        Idempotent. :meth:`layer_table` applies it, so every table is right;
        a caller that goes on to compile, caption or export the spec applies
        it too and reads the result (the GUI's ``plot_service._load``,
        ``scistackstats.tables.load_tables``). It is never what a plot
        stores: Plot Studio keeps the names only."""
        from dataclasses import replace

        from ..model.derived import in_use

        uses = list(getattr(spec, "uses", None) or ())
        if not uses:
            return spec
        keys, groupings, missing = in_use(self.project_keys(), uses)
        if missing:
            Log.warn(
                "[derived_keys] %s uses %s, which the project does not have (deleted?): not applied",
                spec.display_name(), missing, layer=LAYER,
            )
        derived = {**keys, **spec.derived_keys}
        joined = [*spec.factor_variables, *(g for g in groupings if g not in spec.factor_variables)]
        if derived == dict(spec.derived_keys) and joined == list(spec.factor_variables):
            return spec
        Log.debug(
            "[derived_keys] %s uses %s: keys %s, joined %s",
            spec.display_name(), uses, list(keys), [g.label for g in groupings], layer=LAYER,
        )
        return replace(spec, derived_keys=derived, factor_variables=joined)

    def layer_table(self, spec: "PlotSpec") -> LongTable:
        """The ONE stacked table of a layered spec's drawn layers
        (``reduce.layers.build_layer_table``), memoized beside the variables'
        tables: resolve's plan cache keys on the table's identity, so the same
        layers must give the same object until the data moves.

        Keyed on what changes the rows: each drawn layer's name, kind and
        slots (variable + variant + freeze), and the groupings. Colours,
        weights and every whole-plot setting are not part of it.
        """
        import json

        from ..model import slots as slot_rules
        from ..model.compiled import reduction_groups
        from ..reduce.layers import build_layer_table

        spec = self.spec_in_use(spec)
        derived_keys = dict(spec.derived_keys)
        # Which reduction group each layer is in (compiled.reduction_groups):
        # the tables are built per group, so a Summary toggled on ONE layer
        # (a new grouping) must not reuse the old grouping's tables.
        group_of = {
            layer.name: index
            for index, group in enumerate(reduction_groups(spec))
            for layer in group
        }
        # Every layer (axis lines are joined into the stack too). Filters are
        # not stacking's: they apply to the stacked table (`compile_spec`).
        key = (
            "layers",
            json.dumps(
                [
                    # The kind only as far as stacking reads it (which layers
                    # stack, whether x loads): its group. Line -> Band keeps
                    # the SAME table, so resolve's plan cache is reused.
                    [
                        layer.name,
                        slot_rules.stack_group(layer.kind),
                        group_of.get(layer.name),
                        {n: s.to_dict() for n, s in layer.slots.items()},
                        # An axis line's colour labels are loaded with it.
                        layer.to_dict().get("colour_by"),
                        layer.span,
                        # A Group by re-nests its group's table, and so does a
                        # key the plot draws a panel each for (split_set).
                        partition.split_set(layer.group_by, spec.roles),
                    ]
                    for layer in spec.layers
                ],
                sort_keys=True,
            ),
            tuple(spec.factor_variables),
            # The plot's own key order re-nests the stacked table.
            tuple(getattr(spec, "key_order", None) or ()),
            # Derived keys in effect are columns of the stacked table.
            json.dumps({name: key.to_dict() for name, key in derived_keys.items()}, sort_keys=True),
        )
        variables = [
            slot.variable for layer in spec.layers for slot in layer.slots.values() if slot.variable
        ]
        self._revalidate([*variables, *(g.variable for g in spec.factor_variables)])
        memo = self._current_table_cache()
        cached = memo.get(key, _EVICTED)
        if cached is not _EVICTED:
            Log.info("layer_table(%s): table cache HIT", spec.display_name(), layer=LAYER)
            return cached
        table = build_layer_table(
            spec,
            lambda variable, groupings: self.get_table([variable], factor_variables=groupings),
            derived_keys,
        )
        memo[key] = table
        while len(memo) > TABLE_CACHE_ENTRIES:
            memo.pop(next(iter(memo)))
        return table

    def get_table(
        self,
        measures: list[str],
        *,
        factor_variables: "list[FactorVariable] | None" = None,
    ) -> LongTable:
        """ONE variable's long table, built once per distinct request.

        ``measures`` names exactly one variable (a list, so every caller keeps
        one call shape). Several variables in one figure are LAYERS
        (:meth:`layer_table`), which narrows each to its variant and stacks
        them; there is no second way to stack (one owner, CLAUDE.md NOTE 4).

        **Why this is memoized.** Building the table is melt + stack + join, and
        the panel asks for the same one repeatedly: ``plot_resolve`` and
        ``plot_capabilities`` each build it on every control change, so a single
        click paid for it twice, and four concurrent resolves paid for it eight
        times. The 2026-09-11 log shows exactly that — ``melted 'FilteredEMG'``
        and ``stacked [...]`` repeating in pairs on every action while
        ``load_variable`` (the layer below, already cached) ran once.

        Keyed on everything that changes the result. Note ``measures`` is
        order-sensitive and stays a tuple rather than a set: the order decides
        which measure is primary and what the ``Variable`` column's level order
        is.

        **Sharing a table between callers is safe** because nothing downstream
        mutates it — ``panel_assignment.with_panels`` copies before writing its factor,
        and every other step (filters, explode, aggregate) builds a new frame.
        There is no in-place write anywhere in ``scistackplot`` or
        ``scistackplotdb``, and ``test_a_cached_table_is_not_mutated_by_use``
        exists to keep it that way.

        Staleness is the caller's business, as it already was for the frames
        underneath: a run that writes records drops the whole source
        (``plot_service.invalidate``), and this cache goes with it.
        """
        # Before the memo is consulted, not after a hit: a source that can ask
        # its store whether the variables moved (scistackplotdb's content
        # fingerprint) drops what is stale HERE, or a memo hit would serve a
        # table the database has moved past. That is exactly what happened
        # for a record written by a terminal run, and for a schema exclusion
        # (2026-09-19, scistackplotdb/tests/test_schema_exclusions.py) — the
        # frame cache re-validated itself, but only on the miss path this hit
        # never reached.
        if len(measures) != 1:
            raise ValueError(
                f"get_table loads ONE variable; got {list(measures)}. Several "
                f"variables in one figure are layers (layer_table)."
            )
        self._revalidate(
            [*measures, *(group.variable for group in (factor_variables or ()))]
        )
        memo = self._current_table_cache()
        key = (tuple(measures), tuple(factor_variables or ()))
        label = f"get_table({', '.join(measures)})"
        cached = memo.get(key, _EVICTED)
        if cached is not _EVICTED:
            # Hit/miss at INFO because it changes the cost of a request by orders
            # of magnitude, and because a hold measured in milliseconds is only
            # explicable one of two ways — cached, or the data is smaller than it
            # looks. On 2026-09-13 a 16 ms `plot_resolve` hold could not be
            # attributed to either (.claude/plot-at-scale-plan.md §1).
            Log.info("%s: table cache HIT", label, layer=LAYER)
            return cached

        def _build():
            # Re-checked inside the single-flight slot: another thread may have
            # finished this exact build while we were claiming it, in which case
            # there is nothing to do. Without this the owner of a slot claimed a
            # moment after a build completed would rebuild anyway.
            cached = memo.get(key, _EVICTED)
            if cached is not _EVICTED:
                Log.info("%s: table cache HIT (filled while waiting)", label, layer=LAYER)
                return cached

            Log.info("%s: table cache MISS — building", label, layer=LAYER)
            with Log.timer(label, layer=LAYER) as timer:
                with timer.phase("build_table"):
                    table = self._build_table(
                        measures, factor_variables=factor_variables
                    )
                    table = self._attach_project_sources(table)
                    table = with_grouping_labels(table, factor_variables)
                # Size the result in cells and SAMPLES, not just rows: a row count
                # cannot tell 4190 short arrays from 4190 quarter-million-sample
                # ones, and that distinction is the whole question for a plot that
                # will not return. Scanning only the measure columns keeps this one
                # O(cells) pass over data the build just touched anyway.
                with timer.phase("measure_extent"):
                    measured = list(measures)
                    extent = frame_extent(table.frame, measured)
            # Plain INFO, not timer.note: note() is silent on a non-live timer,
            # and this is the one number the diagnosis actually turns on.
            Log.info("%s: built %s", label, format_extent(extent), layer=LAYER)
            # Published BEFORE the single-flight slot is released, so a caller
            # arriving after the release finds the memo rather than a free slot.
            memo[key] = table
            while len(memo) > TABLE_CACHE_ENTRIES:
                # Insertion-ordered dict: the oldest key is the first one.
                memo.pop(next(iter(memo)))
            return table

        # Concurrent callers for the same key WAIT for one build rather than each
        # doing it. The panel fires several requests at once and they all want
        # this table; before this, two of them built the same 5.2 GB frame side by
        # side (.claude/plot-at-scale-plan.md §7.1).
        return self._table_single_flight().run(
            key,
            _build,
            on_wait=lambda: Log.info(
                "%s: build already in flight — waiting for it", label, layer=LAYER
            ),
        )

    def _cache_generation(self) -> Hashable:
        """What else, besides the rows, a built table depends on.

        ``None`` here: a flat source's tables depend on its rows alone. A
        source whose tables also bake in outside configuration overrides this —
        ``ScidbSource`` returns the project's declared ``[schema_keys]`` level
        order, which every table carries as its factors' level order. A change
        drops every built table (:meth:`_current_table_cache`); without it an
        edit to scistack.toml reached no figure until the panel was reopened.
        """
        return None

    def _aliases_source(self) -> "Callable[[], dict] | None":
        """The live reader of this source's PROJECT display aliases, or None.

        None here: a CSV or a DataFrame has no project. ``ScidbSource``
        returns one that reads the project's ``[aliases]`` (``scifor.project.aliases``)
        on every call. Deliberately NOT part of :meth:`_cache_generation`:
        aliases are display only, so editing one must not drop a built table.
        """
        return None

    def _colors_source(self) -> "Callable[[], dict] | None":
        """The live reader of this source's PROJECT mark colours, or None —
        :meth:`_aliases_source`'s twin for ``[colors]`` (``scifor.project.colors``).
        Not part of :meth:`_cache_generation` either: colours are display
        only."""
        return None

    def _units_source(self) -> "Callable[[], dict] | None":
        """The live reader of this source's PROJECT ``[units]``, or None —
        the twin of :meth:`_colors_source` (``scifor.project.units``)."""
        return None

    def _attach_project_sources(self, table: LongTable) -> LongTable:
        """``table`` carrying :meth:`_aliases_source` and
        :meth:`_colors_source`, set once at build time (a copy, before it is
        published to the memo — nothing is mutated)."""
        changes = {}
        aliases = self._aliases_source()
        if aliases is not None and table.aliases_source is None:
            changes["aliases_source"] = aliases
        colors = self._colors_source()
        if colors is not None and table.colors_source is None:
            changes["colors_source"] = colors
        units = self._units_source()
        if units is not None and table.units_source is None:
            changes["units_source"] = units
        return replace(table, **changes) if changes else table

    def _current_table_cache(self) -> dict:
        """The memo, emptied first if :meth:`_cache_generation` has moved.

        Every reader of the memo goes through here, never
        :meth:`_table_cache` directly, or a stale table would be served by
        whichever path forgot to check.
        """
        memo = self._table_cache()
        generation = self._cache_generation()
        previous = getattr(self, "_built_generation", _UNSET)
        if previous is not _UNSET and previous != generation and memo:
            Log.info(
                "table cache: %s changed — dropping %d built table(s)",
                self._generation_label(),
                len(memo),
                layer=LAYER,
            )
            memo.clear()
        self._built_generation = generation
        return memo

    def _generation_label(self) -> str:
        """How :meth:`_current_table_cache` names a change in its log line."""
        return "cache generation"

    def _revalidate(self, variables: list[str]) -> None:
        """Drop cached state for any of ``variables`` whose store has moved.

        A no-op here: an in-memory or CSV source owns its data and nothing can
        change it behind its back. A database-backed source overrides this to
        ask the store (see ``ScidbSource._revalidate``).
        """

    def _table_cache(self) -> dict:
        """The memo, created on first use.

        Lazy rather than set in ``__init__`` so every source inherits the cache
        without having to remember to call up — including the ones that define
        no ``__init__`` at all.
        """
        return lazy_attr(self, "_built_tables", dict)

    def _table_single_flight(self) -> SingleFlight:
        """The in-flight map for :meth:`get_table`, created on first use.

        MUST be one instance per source — two would each dedupe their own
        callers and let the builds race, which is the bug this exists to fix —
        hence the locked lazy init rather than ``getattr``-or-create.
        """
        return lazy_attr(self, "_table_inflight", SingleFlight)

    def invalidate_tables(self) -> None:
        """Drop built tables. Call when the rows underneath may have changed."""
        self._table_cache().clear()

    def _build_table(
        self,
        measures: list[str],
        *,
        factor_variables: "list[FactorVariable] | None" = None,
    ) -> LongTable:
        # `factor_variables` is accepted and ignored: a flat table's factors are
        # already columns of every row, so there is nothing to join in
        # (`groupable_with` returns none).
        table = self._table()
        unknown = [m for m in measures if m not in table.measure_names]
        if unknown:
            raise UnknownMeasureError(
                f"Unknown measure(s) {unknown}. Available: {table.measure_names}"
            )
        # One column of a flat table: the other measure columns leave, so a
        # layer's stack carries only its own value.
        others = [m for m in table.measure_names if m not in measures]
        if not others:
            return table
        return replace(
            table,
            frame=table.frame.drop(columns=others),
            measures=[info for info in table.measures if info.name in measures],
            name=measures[0],
        )

    def joinable_with(self, measure: str) -> list[str]:
        return [m for m in self._table().measure_names if m != measure]

    def groupable_with(self, measure: str) -> "list[FactorVariable]":
        """A flat table's factors are already columns of every row.

        Grouping variables exist because scidb records a subject-level fact
        separately from trial-level data; a CSV has no such split, so there is
        nothing to join in.
        """
        return []

    def groupable_report(self, measure: str) -> dict:
        """Offers and refusals. Nothing to offer and nothing to explain here."""
        return {"offered": [], "rejected": {}}

    def groupable_variables(self, measure: str) -> dict:
        """Nothing to offer, for the reason above — and so nothing to make
        cheap either. Implemented rather than inherited so the picker can call
        it on any source without a ``hasattr`` guard."""
        return {"offered": [], "rejected": {}}

    def groupable_columns(self, measure: str, variable: str) -> dict:
        return {"offered": [], "rejected": {}}

    def stackable_with(self, measure: str) -> list[str]:
        """Same shape, so the two share an axis. A flat table has no levels to
        reconcile, which is the only other thing scidb has to check."""
        table = self._table()
        try:
            shape = table.shape_of(measure)
        except KeyError:
            return []
        return [
            name
            for name in table.measure_names
            if name != measure and table.shape_of(name) is shape
        ]

    def default_measure(self) -> str | None:
        measures = self._table().measure_names
        return measures[0] if measures else None

    def metadata(self) -> dict[str, Any]:
        return {"source": type(self).__name__, "name": self.name}
