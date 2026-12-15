"""The key board: where each key of a plot goes, what a move does, and what
a move would draw (plan ``.claude/plan-plot-studio-key-board.md``, stage 2).

Every key of a levelled plot sits in exactly one of four rows:

=============  =========================================  ==============
row            what the key does                          stored as
=============  =========================================  ==============
``figure``     one figure per level                       ``PlotSpec.figure_by``
``panel``      one panel per level, in every figure       ``PlotSpec.roles[key] = facet``
``mark``       one line / bar per level (this layer)      ``Layer.group_by``
``average``    averaged inside each mark (this layer)     left out of ``Layer.group_by``
=============  =========================================  ==============

The first two are the whole figure's; the last two are each layer's own.

A fifth row, "Not used", is the project's derived keys the plot does not
name in ``PlotSpec.uses`` (.claude/plan-derived-keys-window.md). Such a key
is not in the table, so this module has nothing to count for it: the rail
lists them (it has the project's keys) and adds a name to ``uses`` itself.
Taking a key OUT of use is :func:`unused`, a patch like a move's.

The table's own columns (``ColName``) can be set aside too. They cannot
leave the table, so "Not used" means for them: averaged in every layer, the
chip out of every layer's rows (:func:`set_aside`, ``PlotSpec.set_aside``;
user, 2026-12-15). :func:`brought_back` returns it to "Averaged together".
Schema keys are not offered this: a key of the records' address is always
in a row (user, same day).
This module answers three questions and owns nothing else:

* :func:`placement`: the row of every key, READ from the roles the figure
  is resolved with (``reduce.resolve._plan``), never worked out again;
* :func:`moved`: the stored fields after one key moves to one row (a
  patch the rail applies verbatim, so the GUI holds no rule);
* :func:`counts`: how many figures, panels, marks and records per mark a
  placement draws, counted on the rows the figure is drawn from.

:func:`board_report` puts them together for ``capabilities``: each layer's
rows and, for every move on offer, what it would draw and its patch. The
count of a move is taken on the placement the patch is built from, and
``tests/test_board.py`` checks every offered move against what ``resolve``
then draws.

Why it exists: scistack-debug.log 2026-12-14, 18 resolved configurations to
make three key moves, because figures were a cut in a key order (moving one
key took others out of the figures) and nothing said what a choice would
draw before it was drawn.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from scistacklog import Log

from . import partition
from .spec import LAYER_FACTOR, Filter, PlotKind, Role

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

    from .table import LongTable

LAYER = "scistackplot"

FIGURE, PANEL, MARK, AVERAGE = "figure", "panel", "mark", "average"
#: The rows, in the order the rail shows them. The first two are the whole
#: figure's (every layer); the last two are one layer's own.
ROWS: tuple[str, ...] = (FIGURE, PANEL, MARK, AVERAGE)
FIGURE_ROWS: tuple[str, ...] = (FIGURE, PANEL)

_ROW_OF_ROLE = {Role.ITERATE: FIGURE, Role.FACET: PANEL, Role.COLLAPSE: AVERAGE}

#: Above this many marks in a panel, or figures, a move is flagged before it
#: is made (the renderer's own warning threshold, ``render.base``).
TOO_MANY = 100


@dataclass(frozen=True)
class Counts:
    """What a placement draws: the number of figures, the most panels in a
    figure, the most marks in a panel, and the fewest and most records
    averaged into one mark. All zero for a layer with no rows left."""

    figures: int = 0
    panels: int = 0
    marks: int = 0
    records_min: int = 0
    records_max: int = 0

    @property
    def too_many(self) -> bool:
        return self.figures > TOO_MANY or self.marks > TOO_MANY

    def to_dict(self) -> dict:
        return {
            "figures": self.figures, "panels": self.panels, "marks": self.marks,
            "records_min": self.records_min, "records_max": self.records_max,
            "too_many": self.too_many,
        }


@dataclass(frozen=True)
class Placement:
    """Each row's keys for ONE layer, outermost first."""

    figure: tuple[str, ...] = ()
    panel: tuple[str, ...] = ()
    mark: tuple[str, ...] = ()
    average: tuple[str, ...] = ()

    def row_of(self, key: str) -> str | None:
        return next((row for row in ROWS if key in getattr(self, row)), None)

    @property
    def keys(self) -> list[str]:
        return [key for row in ROWS for key in getattr(self, row)]

    def with_key(self, key: str, row: str, order: list[str]) -> "Placement":
        """This placement with ``key`` in ``row`` and nowhere else; each row
        stays in ``order`` (the table's nesting), except the figures, which
        keep the order they were chosen in (a new one goes last)."""
        rows = {name: [k for k in getattr(self, name) if k != key] for name in ROWS}
        rows[row].append(key)
        for name in (PANEL, MARK, AVERAGE):
            rows[name].sort(key=lambda k: order.index(k) if k in order else len(order))
        return Placement(**{name: tuple(keys) for name, keys in rows.items()})

    def to_dict(self) -> dict:
        return {row: list(getattr(self, row)) for row in ROWS}


# --- what is drawn ---------------------------------------------------------------


def _sizes(frame: "pd.DataFrame", keys: list[str]) -> "pd.Series":
    import pandas as pd

    if not keys:
        return pd.Series([len(frame)])
    return frame.groupby(keys, sort=False, observed=True, dropna=False).size()


def counts(frame: "pd.DataFrame", placed: Placement) -> Counts:
    """What ``placed`` draws from ``frame``: one layer's rows as the figure
    reads them (after its filters), one row per record. A key the frame has
    no column for (filtered to nothing, or another layer's) is skipped."""
    if frame is None or len(frame) == 0:
        return Counts()
    have = set(frame.columns)
    figure = [k for k in placed.figure if k in have]
    panel = [k for k in placed.panel if k in have]
    mark = [k for k in placed.mark if k in have]
    figures = len(_sizes(frame, figure))
    panels = _most(frame, figure, panel)
    marks = _most(frame, [*figure, *panel], mark)
    records = _sizes(frame, [*figure, *panel, *mark])
    return Counts(figures, panels, marks, int(records.min()), int(records.max()))


def _most(frame: "pd.DataFrame", outer: list[str], inner: list[str]) -> int:
    """The most distinct ``inner`` combinations inside one ``outer`` group."""
    if not inner:
        return 1
    distinct = frame.drop_duplicates([*outer, *inner])
    return int(_sizes(distinct, outer).max())


def constant_keys(frame: "pd.DataFrame", placed: Placement) -> list[str]:
    """The averaged keys that hold ONE value inside every mark: averaging
    over them averages nothing (a cycle's ``side`` once ``joint_side = side``
    is kept). Reported so the rail can say "1 per line" on the chip."""
    if frame is None or len(frame) == 0:
        return []
    have = set(frame.columns)
    inside = [k for k in (*placed.figure, *placed.panel, *placed.mark) if k in have]
    out = []
    for key in placed.average:
        if key not in have:
            continue
        distinct = frame.drop_duplicates([*inside, key])
        if int(_sizes(distinct, inside).max()) <= 1:
            out.append(key)
    return out


# --- where each key is -----------------------------------------------------------


def board_keys(table: "LongTable", frame: "pd.DataFrame | None" = None) -> list[str]:
    """The keys of ``table`` that get a chip, outermost first: everything a
    plot level can sort (schema keys, joined variables, derived keys), then
    the table's column factor(s). A column factor is left out when the keys
    read from the column names already say which column a row is
    (``joint`` and ``joint_side`` name LHIP): it would be a chip that can
    change nothing."""
    from .roles import hierarchy_keys

    keys = hierarchy_keys(table)
    for info in table.field_factors:
        if frame is not None and info.name not in frame.columns:
            continue
        named = [
            f.name for f in table.factors
            if f.derived_from == info.name and f.compared_with is None and (frame is None or f.name in frame.columns)
        ]
        if named and frame is not None and len(frame) and int(_most(frame, named, [info.name])) <= 1:
            Log.debug("[board] %s is named by %s: no chip of its own", info.name, named, layer=LAYER)
            continue
        keys.append(info.name)
    return keys


def placement(roles: dict, keys: list[str]) -> Placement:
    """The row of each of ``keys`` under ``roles`` (a resolved assignment:
    ``_Plan.roles``). ITERATE is a figure each, FACET a panel each, COLLAPSE
    averaged; every other role splits the marks (a line each, an x tick)."""
    rows: dict[str, list[str]] = {row: [] for row in ROWS}
    for key in keys:
        if key in roles:
            rows[_ROW_OF_ROLE.get(roles[key], MARK)].append(key)
    return Placement(**{row: tuple(found) for row, found in rows.items()})


def origin_of(table: "LongTable", key: str) -> dict:
    """What kind of key ``key`` is, for its chip: ``schema``, ``derived``
    (from column names or another key), ``comparison`` (a named ``where=``),
    ``joined`` (a column of another variable) or ``columns`` (the table's
    own columns), with the words of its tooltip."""
    info = next(f for f in table.factors if f.name == key)
    fields = {f.name for f in table.field_factors}
    if info.is_field:
        return {"kind": "columns", "text": "The columns of the table"}
    if info.compared_with is not None:
        return {"kind": "comparison", "text": f"Named where=: {info.derived_from} compared with {info.compared_with}"}
    if info.derived_from is not None:
        source = "column names" if info.derived_from in fields else info.derived_from
        return {"kind": "derived", "text": f"Derived key, from {source}"}
    if key in table.schema_levels:
        return {"kind": "schema", "text": "Schema key"}
    return {"kind": "joined", "text": f"Joined: {table.display_of(key)}"}


# --- what a move does ------------------------------------------------------------


@dataclass(frozen=True)
class LayerState:
    """What :func:`moved` needs to know about one layer: where its keys are
    now, what it stores, and which of its keys are column factors."""

    name: str
    placed: Placement
    order: tuple[str, ...]
    group_by: "tuple[str, ...] | None" = None
    lead: bool = False
    #: Column factors: all of them, and those a Group by may name
    #: (``levels.keyed_fields``); the others are placed by a stored role.
    fields: tuple[str, ...] = ()
    keyed: tuple[str, ...] = ()


def refusal(state: LayerState, key: str, row: str, *, needs_sample: bool = False, kind_label: str = "") -> str | None:
    """Why ``key`` cannot go to ``row`` for this layer, or None."""
    if key in state.fields:
        if row == FIGURE:
            return f"{key} is the table's columns: every record holds all of them, so they cannot make separate figures."
    if needs_sample and row != AVERAGE:
        after = state.placed.with_key(key, row, list(state.order))
        if not after.average:
            return (
                f"With every key split, one mark is one record, and a {kind_label} draws a "
                f"distribution of several. Leave at least one key in Averaged together."
            )
    return None


def moved(
    stored: dict,
    layers: list[LayerState],
    layer: str,
    key: str,
    row: str,
) -> dict:
    """The stored fields after ``key`` moves to ``row``: THE one statement
    of what a move writes. ``stored`` holds the plot's ``roles``, ``groups``
    and ``key_order`` as stored; ``layers`` every levelled layer; ``layer``
    names the one whose rows the user is looking at (it decides only which
    layer a move to ``mark`` / ``average`` is for).

    * to ``figure``: the key joins the figure set, for every layer;
    * to ``panel``: a panel each (``roles[key] = facet``), for every layer;
    * to ``mark`` / ``average``: this layer's own. A key that LEAVES the top
      half this way stays split in every other layer (a line each), so no
      layer starts averaging by surprise (user rule, 2026-12-13).

    Every layer's set is written (figure keys, its mark keys, the panel
    keys), so the first move turns a plot stored as levels into one stored
    as sets, as the first Group by click did. A layer drawn over another
    that was COARSER than the figure (its stored set left a figure key out)
    stays so.

    Returns the patch: ``figure_by``, the ``figure_level`` and ``key_order``
    it lowers to (``partition.figure_nesting``), ``roles``, ``groups``,
    ``mark_level`` and ``layers: {name: {group_by, level, summary}}``.
    """
    if row not in ROWS:
        raise ValueError(f"{row!r} is not a row of the board; rows are {list(ROWS)}")
    first = next((s for s in layers if s.lead), layers[0])
    selected = next(s for s in layers if s.name == layer)
    was_top = selected.placed.row_of(key) in FIGURE_ROWS
    figure_by = [k for k in first.placed.figure if k != key] + ([key] if row == FIGURE else [])
    panels = [k for k in first.placed.panel if k != key] + ([key] if row == PANEL else [])

    roles = {name: str(getattr(role, "value", role)) for name, role in (stored.get("roles") or {}).items()}
    groups = [name for name in (stored.get("groups") or []) if name != key]
    # An explicit role always wins over a set, so the moved key's goes; the
    # panel keys keep theirs (that IS how a panel is stored).
    roles.pop(key, None)
    for name in panels:
        roles[name] = Role.FACET.value
    if key in selected.fields and key not in selected.keyed and row == MARK:
        # Unkeyed columns are a panel each unless told otherwise.
        roles[key] = Role.GROUP.value
        groups.append(key)
    if key in selected.fields and key not in selected.keyed and row == AVERAGE:
        # ... and no Group by can name them (``levels.keyed_fields``), so
        # leaving them out of one says nothing: the stored role does. The
        # columns are then averaged into each mark, in every layer (user,
        # 2026-12-15: allowed; whether a mean of "ROM - Left" and
        # "ROM - Right" is meant is the user's to judge, and the members
        # list says it: :func:`columns_note`).
        roles[key] = Role.COLLAPSE.value
        Log.info(
            "[board] %s (the table's columns, no key read from their names) -> averaged "
            "into each mark, in every layer: stored as roles[%s] = collapse", key, key, layer=LAYER,
        )

    layer_patch: dict[str, dict] = {}
    for state in layers:
        marks = list(state.placed.mark)
        if row in FIGURE_ROWS:
            marks = [k for k in marks if k != key]
        elif state.name == layer:
            marks = [k for k in marks if k != key] + ([key] if row == MARK else [])
        elif was_top and key not in marks and key in state.order:
            marks.append(key)
        marks = [k for k in marks if k not in state.fields or k in state.keyed]
        marks.sort(key=lambda k: state.order.index(k) if k in state.order else len(state.order))
        coarse = (
            {k for k in state.placed.figure if k not in state.group_by}
            if state.group_by is not None and not state.lead
            else set()
        )
        group_by = [*(k for k in figure_by if k not in coarse), *marks, *(k for k in panels if k not in marks)]
        layer_patch[state.name] = {"group_by": group_by, "level": None, "summary": False}

    # The stored order with the figure keys taken out: they are put back in
    # front by the lowering. A key that LEAVES the figures is therefore back
    # where the dataset has it, not stranded above the keys it was a figure
    # of (trial above cycle again, so a mean is still cycles within trials).
    inside_order = [k for k in (stored.get("key_order") or []) if k not in first.placed.figure]
    order, level = partition.figure_nesting(figure_by, inside_order)
    return {
        "figure_by": figure_by,
        "figure_level": level,
        "key_order": order,
        "roles": roles,
        "groups": groups,
        "mark_level": None,
        "layers": layer_patch,
    }


def unused(source, stored: dict, layers: list[LayerState], key: str) -> dict:
    """The stored fields after the plot stops using the project's derived
    key ``key`` (the board's "Not used" row): THE one statement of what
    that writes. ``source`` is the plot as stored (a ``PlotSpec``).

    The key leaves ``uses`` and everything that names it: the figure set,
    the panels, every layer's set and its own ``where``, a Colour by, the
    key order, and the filters on it (a where key's "only Ipsi" must not
    come back unasked when the key is used again). The patch has a move's
    fields (:func:`moved`) plus ``uses``, ``filters`` and, per layer,
    ``where`` / ``colour_by``."""
    from dataclasses import asdict

    first = next((s for s in layers if s.lead), layers[0])
    patch = moved(stored, layers, first.name, key, AVERAGE)
    patch["key_order"] = [k for k in patch["key_order"] if k != key]
    patch["uses"] = [name for name in source.uses if name != key]
    patch["filters"] = [asdict(flt) for flt in source.filters if flt.column != key]
    for layer in source.layers:
        fields = patch["layers"].setdefault(layer.name, {})
        if "group_by" in fields:
            fields["group_by"] = [k for k in fields["group_by"] if k != key]
        if any(flt.column == key for flt in layer.where):
            fields["where"] = [asdict(flt) for flt in layer.where if flt.column != key] or None
        if layer.colour_by == key:
            fields["colour_by"] = None
    Log.info("[board] %s not used any more: uses %s", key, patch["uses"], layer=LAYER)
    return patch


def set_aside(source, stored: dict, layers: list[LayerState], key: str) -> dict:
    """The stored fields after a key of the DATA is set aside (the board's
    "Not used" row): THE one statement of what that writes. The key leaves
    the figure set, the panels, every layer's set and a Colour by, so it is
    averaged in every layer, and its name joins ``PlotSpec.set_aside``. It
    keeps its place in the key order and its filters (the rows plotted do
    not change). A move's fields (:func:`moved`) plus ``set_aside`` and, per
    layer, ``colour_by``."""
    first = next((s for s in layers if s.lead), layers[0])
    patch = moved(stored, layers, first.name, key, AVERAGE)
    for layer in source.layers:
        fields = patch["layers"].setdefault(layer.name, {})
        if "group_by" in fields:
            fields["group_by"] = [k for k in fields["group_by"] if k != key]
        if layer.colour_by == key:
            fields["colour_by"] = None
    patch["set_aside"] = [*(k for k in source.set_aside if k != key), key]
    Log.debug("[board] %s set aside (averaged in every layer): set_aside %s", key, patch["set_aside"], layer=LAYER)
    return patch


def set_aside_refusal(layers: list[LayerState], key: str) -> str | None:
    """Why ``key`` cannot be set aside, or None: the reason it cannot be
    averaged in one of the layers that have it (:func:`refusal`). Nothing
    refuses today (unkeyed columns were refused until 2026-12-15); kept so
    the report has one place to ask."""
    for state in layers:
        if key in state.order:
            reason = refusal(state, key, AVERAGE)
            if reason is not None:
                return reason
    return None


def brought_back(source, stored: dict, layers: list[LayerState], key: str) -> dict:
    """The stored fields after a set-aside key is used again: it stays
    averaged in every layer (to be moved from there) and leaves
    ``PlotSpec.set_aside``, so each layer's "Averaged together" shows it."""
    first = next((s for s in layers if s.lead), layers[0])
    patch = moved(stored, layers, first.name, key, AVERAGE)
    patch["set_aside"] = [k for k in source.set_aside if k != key]
    return patch


def apply_patch(spec, patch: dict):
    """``spec`` (a ``PlotSpec``) with a :func:`moved` patch applied: what the
    rail does with the patch it is sent, for library callers and tests."""
    from dataclasses import replace

    def edited(layer):
        fields = dict(patch["layers"].get(layer.name) or {})
        if "where" in fields:
            fields["where"] = [Filter(**flt) for flt in (fields["where"] or [])]
        return replace(layer, **fields) if fields else layer

    layers = [edited(layer) for layer in spec.layers]
    extra = {}
    if "uses" in patch:
        extra["uses"] = list(patch["uses"])
    if "set_aside" in patch:
        extra["set_aside"] = list(patch["set_aside"])
    if "filters" in patch:
        extra["filters"] = [Filter(**flt) for flt in patch["filters"]]
    return replace(
        spec,
        layers=layers,
        **extra,
        figure_by=list(patch["figure_by"]),
        figure_level=patch["figure_level"],
        key_order=list(patch["key_order"]),
        roles={name: Role(role) for name, role in patch["roles"].items()},
        groups=list(patch["groups"]),
        mark_level=patch["mark_level"],
    )


# --- the report ------------------------------------------------------------------


@dataclass
class _LayerBoard:
    state: LayerState
    frame: Any
    table: Any
    kind: PlotKind
    needs_sample: bool


def _layer_boards(spec, table, entries: list[dict]) -> tuple[list[_LayerBoard], dict[str, str]]:
    """One board per LEVELLED drawn layer (``capability.layer_summary`` says
    which: it reports a Group by for exactly those), and the reason for each
    layer that has none."""
    from ..reduce.resolve import _plan
    from .compiled import reduction_groups
    from .levels import keyed_fields
    from .roles import SAMPLE_NEEDING_KINDS

    source = spec.source if getattr(spec, "source", None) is not None else spec
    group_of = {
        layer.name: index for index, group in enumerate(reduction_groups(source)) for layer in group
    }
    compiled = [spec, *spec.overlays]
    tables = [table, *table.overlays]
    by_name = {layer.name: layer for layer in source.layers}
    plans: dict[int, Any] = {}
    boards: list[_LayerBoard] = []
    reasons: dict[str, str] = {}
    for entry in entries:
        name = entry["name"]
        if entry.get("axis_line"):
            continue
        if not entry.get("drawn"):
            reasons[name] = "This layer draws nothing yet."
            continue
        if entry.get("group_by") is None:
            reasons[name] = "This plot type places its keys by its own rule."
            continue
        index = group_of.get(name, 0)
        part = tables[index] if index < len(tables) else None
        if part is None or index >= len(compiled):
            reasons[name] = "This layer's data could not be loaded."
            continue
        if index not in plans:
            try:
                plans[index] = _plan(compiled[index], part)
            except Exception as exc:  # noqa: BLE001 - a description, never the figure
                Log.warn("[board] %s: not placed, its figure cannot be planned: %s", name, exc, layer=LAYER)
                plans[index] = None
        plan = plans[index]
        if plan is None:
            reasons[name] = "This layer cannot be drawn as it is set up."
            continue
        frame = plan.frame
        if LAYER_FACTOR in frame.columns:
            frame = frame[frame[LAYER_FACTOR].astype(str) == name]
        keys = board_keys(plan.table, frame)
        # Only the key columns: every count below is a group-by over them,
        # and the measure column holds whole arrays.
        frame = frame[[key for key in keys if key in frame.columns]]
        layer = by_name[name]
        fields = tuple(f.name for f in plan.table.field_factors)
        boards.append(
            _LayerBoard(
                state=LayerState(
                    name=name,
                    placed=placement(plan.roles, keys),
                    order=tuple(keys),
                    group_by=None if layer.group_by is None else tuple(layer.group_by),
                    lead=bool(entry.get("lead")),
                    fields=fields,
                    keyed=tuple(keyed_fields(plan.table)),
                ),
                frame=frame,
                table=plan.table,
                kind=layer.kind,
                needs_sample=layer.kind in SAMPLE_NEEDING_KINDS and layer.kind is not PlotKind.BAND,
            )
        )
    return boards, reasons


def board_report(spec, table, entries: list[dict]) -> dict:
    """The key board for ``capabilities``: ``spec`` compiled, ``table`` its
    stacked table, ``entries`` ``capability.layer_summary``'s.

    ``available`` / ``reason``
        Whether the plot has a board at all (it needs a plot level). Without
        one, ``start`` is the patch that gives it one (one figure, every key
        inside it).
    ``keys``
        ``{key: {label, kind, text}}``: what each key is called and where it
        comes from (:func:`origin_of`).
    ``layers``
        ``{layer: {available, reason, mark, rows, counts, values, constant}}``:
        its four rows, what they draw (:class:`Counts`), each key's number
        of values in the rows plotted, and the averaged keys that cannot
        vary inside a mark.
    ``moves``
        ``[{layer, key, row, available, reason, counts, patch}]``: every
        other row of every key, what moving there would draw, and the
        stored fields it writes (:func:`moved`).
    ``unuse``
        ``{key: patch}`` for each key on the board that the plot uses from
        its project (``PlotSpec.uses``): what moving it to "Not used"
        writes (:func:`unused`).
    ``aside``
        ``{key: {available, reason, patch}}`` for the table's column
        factor(s) (``ColName``): what moving it to "Not used" writes
        (:func:`set_aside`), or why it cannot go there. No other key of
        the data is offered it.
    ``set_aside``
        ``{key: patch}`` for each key that IS set aside
        (``PlotSpec.set_aside``, and averaged in every layer): the patch
        that brings it back (:func:`brought_back`). These keys are left out
        of every layer's ``rows``: the "Not used" row shows them.
    """
    if spec.figure_level is None:
        # A plot from before levels: each key has a role of its own. The
        # board cannot show that, but it can take the plot over: ``start``
        # is the patch that puts every key inside one figure, from where
        # each is moved to its row.
        Log.info("[board] no plot level (roles %s): offering to start from one figure", dict(spec.roles), layer=LAYER)
        return {
            "available": False,
            "reason": "This plot was made before the board: each key has a role of its own.",
            "start": {
                "figure_by": [], "figure_level": partition.WHOLE_DATASET, "key_order": list(spec.key_order),
                "roles": {}, "groups": [], "mark_level": None, "layers": {},
            },
            "keys": {}, "layers": {}, "moves": [], "unuse": {}, "aside": {}, "set_aside": {},
        }
    started = time.perf_counter()
    boards, reasons = _layer_boards(spec, table, entries)
    states = [board.state for board in boards]
    stored = {"roles": dict(spec.roles), "groups": list(spec.groups), "key_order": list(spec.key_order)}
    keys: dict[str, dict] = {}
    layers: dict[str, dict] = {name: {"available": False, "reason": reason} for name, reason in reasons.items()}
    moves: list[dict] = []
    for board in boards:
        state, frame = board.state, board.frame
        drawn = counts(frame, state.placed)
        mark = "line" if board.kind is PlotKind.BAND else board.kind.label
        for key in state.order:
            keys.setdefault(key, {"label": board.table.display_of(key), **origin_of(board.table, key)})
        layers[state.name] = {
            "available": True,
            "reason": None,
            "mark": mark,
            "rows": state.placed.to_dict(),
            "counts": drawn.to_dict(),
            "values": {key: int(frame[key].nunique(dropna=False)) for key in state.order if key in frame.columns},
            "constant": constant_keys(frame, state.placed),
        }
        Log.info(
            "[board] %s: figures %s, panels %s, %ss %s, averaged %s -> %d figure(s) x %d panel(s) x %d %s(s), %d..%d record(s) each",
            state.name, list(state.placed.figure), list(state.placed.panel), mark, list(state.placed.mark),
            list(state.placed.average), drawn.figures, drawn.panels, drawn.marks, mark,
            drawn.records_min, drawn.records_max, layer=LAYER,
        )
        for key in state.order:
            for row in ROWS:
                if state.placed.row_of(key) == row:
                    continue
                reason = refusal(state, key, row, needs_sample=board.needs_sample, kind_label=board.kind.label)
                after = state.placed.with_key(key, row, list(state.order))
                moves.append(
                    {
                        "layer": state.name, "key": key, "row": row,
                        "available": reason is None, "reason": reason,
                        "counts": counts(frame, after).to_dict(),
                        "patch": None if reason is not None else moved(stored, states, state.name, key, row),
                    }
                )
    Log.info(
        "[board] %d layer(s), %d key(s), %d what-if move(s) in %.0f ms",
        len(boards), len(keys), len(moves), 1000 * (time.perf_counter() - started), layer=LAYER,
    )
    source = spec.source if getattr(spec, "source", None) is not None else spec
    unuse = {
        key: unused(source, stored, states, key)
        for key in (getattr(source, "uses", None) or [])
        if states and key in keys
    }
    # Keys of the data and "Not used". A name in ``set_aside`` is shown there
    # only while every layer averages it: one a layer splits by after all (a
    # spec edited by hand, a layer added since) is shown where it is drawn.
    named = [key for key in (getattr(source, "set_aside", None) or []) if key in keys]
    parked = [key for key in named if all(s.placed.row_of(key) in (AVERAGE, None) for s in states)]
    if set(named) - set(parked):
        Log.warn(
            "[board] set aside but still split by a layer, so shown in its row: %s",
            sorted(set(named) - set(parked)), layer=LAYER,
        )
    for key in parked:
        for name in layers:
            rows = layers[name].get("rows")
            if rows:
                rows[AVERAGE] = [k for k in rows[AVERAGE] if k != key]
    for move in moves:
        # A set-aside key that is moved to a row is used again.
        if move["patch"] is not None and move["key"] in named:
            move["patch"]["set_aside"] = [k for k in source.set_aside if k != move["key"]]
    back = {key: brought_back(source, stored, states, key) for key in parked} if states else {}
    aside: dict[str, dict] = {}
    columns = {key for state in states for key in state.fields}
    for key in keys:
        if key not in columns or key in unuse or key in parked:
            continue
        reason = set_aside_refusal(states, key)
        aside[key] = {
            "available": reason is None, "reason": reason,
            "patch": None if reason is not None else set_aside(source, stored, states, key),
        }
    if parked:
        Log.info("[board] not used (keys of the data, averaged in every layer): %s", parked, layer=LAYER)
    return {
        "available": True, "reason": None, "keys": keys, "layers": layers, "moves": moves,
        "unuse": unuse, "aside": aside, "set_aside": back,
    }


# How many records of one mark are listed (the count is always the whole).
MEMBER_LIMIT = 200


def _plain(value: Any) -> Any:
    """A key value as JSON carries it."""
    if value is None or (isinstance(value, float) and value != value):
        return None
    item = getattr(value, "item", None)
    return item() if callable(item) else value


def _mark_members(spec, table, layer: str, figure: "dict[str, Any] | None" = None, limit: int = MEMBER_LIMIT) -> dict:
    """Which records each mark of ``layer`` is made of, in ONE figure: the
    answer to "am I plotting what I think I am plotting?".

    ``figure`` names the figure by its key values (``{key: value}``; the
    first figure when None or when it matches none). Read from the same rows
    and the same placement as the board (:func:`_layer_boards`), so the list
    is what the figure averages, not a second opinion.

    Returns ``{available, reason, layer, mark, figure, figures, averaged,
    unequal, marks}``. ``marks`` is one entry per mark, in the
    figure's order: ``{panel, mark, records, rows, truncated}`` where
    ``panel`` and ``mark`` are ``{key: value}``, ``records`` is how many
    records the mark averages and ``rows`` lists them by the averaged keys
    (``averaged``), at most ``limit``. ``unequal`` says the marks do not all
    hold the same number of records.
    """
    from .capability import layer_summary

    boards, reasons = _layer_boards(spec, table, layer_summary(spec, table))
    board = next((b for b in boards if b.state.name == layer), None)
    if board is None:
        reason = reasons.get(layer, f"There is no layer named {layer}.")
        Log.info("[members] %s: no list: %s", layer, reason, layer=LAYER)
        return {"available": False, "reason": reason, "layer": layer, "marks": []}
    placed, frame = board.state.placed, board.frame
    mark = "line" if board.kind is PlotKind.BAND else board.kind.label
    present = lambda keys: [key for key in keys if key in frame.columns]  # noqa: E731
    figure_keys, panel_keys = present(placed.figure), present(placed.panel)
    mark_keys, averaged = present(placed.mark), present(placed.average)

    shown: dict[str, Any] = {}
    figures = 1
    if figure_keys:
        every = frame[figure_keys].drop_duplicates()
        figures = len(every)
        wanted = {key: str(value) for key, value in (figure or {}).items() if key in figure_keys}
        match = every
        for key, value in wanted.items():
            match = match[match[key].astype(str) == value]
        if wanted and match.empty:
            Log.warn("[members] %s: no figure matches %s; listing the first of %d", layer, wanted, figures, layer=LAYER)
        first = (match if not match.empty else every).iloc[0]
        shown = {key: _plain(first[key]) for key in figure_keys}
        for key in figure_keys:
            frame = frame[frame[key].astype(str) == str(first[key])]

    split = [*panel_keys, *mark_keys]
    groups = frame.groupby(split, sort=False, dropna=False) if split else [((), frame)]
    marks: list[dict] = []
    for value, rows in groups:
        value = value if isinstance(value, tuple) else (value,)
        named = dict(zip(split, value))
        members = rows[averaged].drop_duplicates() if averaged else rows.iloc[:1, :0]
        marks.append(
            {
                "panel": {key: _plain(named[key]) for key in panel_keys},
                "mark": {key: _plain(named[key]) for key in mark_keys},
                "records": int(len(rows)),
                "rows": [[_plain(v) for v in row] for row in members.head(limit).itertuples(index=False, name=None)],
                "truncated": bool(len(members) > limit),
            }
        )
    sizes = sorted({entry["records"] for entry in marks})
    unequal = len(sizes) > 1
    note = columns_note(board.state, frame, averaged, mark)
    Log.info(
        "[members] %s, figure %s (of %d): %d %s(s), averaged over %s, %s record(s) each",
        layer, shown, figures, len(marks), mark, averaged,
        "..".join(str(n) for n in (sizes[:1] + sizes[-1:] if unequal else sizes[:1])), layer=LAYER,
    )
    if unequal:
        Log.warn(
            "[members] %s, figure %s: its %ss do not average the same number of records (%s)",
            layer, shown, mark, ", ".join(str(entry["records"]) for entry in marks[:12]), layer=LAYER,
        )
    return {
        "available": True, "reason": None, "layer": layer, "mark": mark, "figure": shown, "figures": figures,
        "averaged": averaged, "unequal": unequal, "marks": marks, "columns_note": note,
    }


def columns_note(state: LayerState, frame: "pd.DataFrame", averaged: list[str], mark: str) -> str | None:
    """What to say when a mark is a mean ACROSS THE TABLE'S COLUMNS
    (``ColName`` is averaged), or None. THE one wording, shown above the
    members list: only the user knows whether the columns are one quantity
    measured several ways (left and right) or different quantities, where a
    mean of them means nothing."""
    columns = [key for key in averaged if key in state.fields]
    if not columns:
        return None
    key = columns[0]
    names = [str(v) for v in frame[key].drop_duplicates().tolist()]
    if len(names) < 2:
        return None
    listed = ", ".join(repr(n) for n in names[:6]) + (f" and {len(names) - 6} more" if len(names) > 6 else "")
    note = (
        f"Each {mark} is a mean across the table's {len(names)} columns ({listed}): {key} is averaged. "
        f"If the columns are different quantities, move {key} to a row that separates them."
    )
    Log.info("[members] %s: %s", state.name, note, layer=LAYER)
    return note


def mark_members(spec, table, layer: str, figure: "dict[str, Any] | None" = None, limit: int = MEMBER_LIMIT) -> dict:
    """:func:`_mark_members` for a caller's own spec and table (layered or
    compiled, a variable's table or the stacked one: ``boundary.takes_compiled``)."""
    from .boundary import takes_compiled

    return takes_compiled(_mark_members)(spec, table, layer, figure, limit)
