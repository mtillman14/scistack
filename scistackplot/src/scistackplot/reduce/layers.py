"""A layered ``PlotSpec``'s data: ONE long table, every drawn layer stacked.

:func:`build_layer_table` is the single owner of "which rows each layer
draws" for every source (scidb, CSV, a DataFrame). A source supplies one
variable's table (``DataSource.get_table([variable])``); this module does the
rest, the same way for all of them:

1. **each slot narrowed to its one variant** (``variants.narrow_slot``): the
   variant columns leave (one variant is not a factor), and the locations not
   run at it are listed for "Not plotted";
2. **a layer's slots matched on schema keys only** (user, 2026-12-09: the
   slots are fully independent): the coarser slot is broadcast onto the finer
   rows, e.g. a subject-level x onto every trial's y;
3. **the layers stacked**: each layer's ``value``/``y`` values in ONE column,
   ``compiled.Y_MEASURE``, its ``x`` values in ``compiled.X_MEASURE``, and a
   ``Layer`` factor (``compiled.LAYER_FACTOR``) naming the layer of each row.

Only the layers of one **reduction group** stack (``compiled.reduction_groups``:
same stack group, same reduction settings). A plot of several groups gets one
stacked table per group: the lead group's is the table returned, the others
ride on it as ``LongTable.overlays`` and ``reduce.compose`` overlays their
figures (2026-12-10, ``.claude/plan-plot-per-layer-reduction.md``).

Inside a group, stacking needs every layer to be the same kind of
observation: the same value shape and the same schema keys. A layer that
differs is LEFT OUT with its reason in ``LongTable.layer_notes`` rather than
failing the whole figure, so adding a layer can never break the layers already
drawn.

Axis-line layers are not rows: each axis line's variable is narrowed to its
slot's variant like any slot and joined onto the stacked rows on the schema
keys it is recorded at, as a scalar measure named after the variable
(:func:`_attach_axis_lines`, via ``reference.join_reference``); ``reduce.
reference`` then draws its lines (``CompiledSpec.references``). Loaded here,
for every source, so a CSV's axis line is read the way a scidb one is.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Callable, Literal

import pandas as pd

from scistacklog import Log

from ..model import slots as slot_rules
from ..model.compiled import LAYER_FACTOR, X_MEASURE, Y_MEASURE, slot_of, variable_text
from ..model.spec import FactorVariable, Layer, PlotSpec
from ..model.table import FactorInfo, LongTable, MeasureInfo
from .derived_keys import apply_derived_keys
from .variants import narrow_slot

LAYER = "scistackplot"

#: ``LongTable.absent``'s reason column: why a location of a layer is missing.
ABSENT_REASON = "__reason"
#: The variable has no record at the location.
ABSENT_NO_RECORD = "no_record"
#: The variable has a record there, but not at the slot's variant.
ABSENT_NOT_RUN = "not_run"

JoinKind = Literal["identical", "broadcast", "incompatible"]


def join_kind(levels_a: list[str], levels_b: list[str]) -> JoinKind:
    """Whether two variables' rows can be paired: the same key SET, one a
    subset of the other (the smaller is broadcast onto the larger: a
    subject-level Mass onto trial-level Speed; a person-level age onto a
    cross-branch Purchase), or neither (no record names both, refused).
    Sets, not prefixes: docs/claude/branched-schema-keys.md."""
    keys_a, keys_b = set(levels_a), set(levels_b)
    if keys_a == keys_b:
        return "identical"
    if keys_a < keys_b or keys_b < keys_a:
        return "broadcast"
    return "incompatible"


def joinable(levels_a: list[str], levels_b: list[str]) -> bool:
    return join_kind(levels_a, levels_b) != "incompatible"


#: ``table_for(variable, factor_variables)``: one variable's long table.
TableFor = Callable[[str, list[FactorVariable]], LongTable]


def build_layer_table(
    spec: PlotSpec, table_for: TableFor, derived_keys: "dict | None" = None
) -> LongTable:
    """The lead reduction group's stacked table, with every other group's on
    it as ``overlays`` (module docstring). A plot of one group: that
    group's table, exactly as before groups existed.

    An overlay group that cannot be loaded at all is ``None`` in
    ``overlays`` (the positions match ``CompiledSpec.overlays``), its
    layers' reasons in ``layer_notes``. The lead group failing raises, as a
    plot whose every layer fails always did.

    ``derived_keys`` are the derived keys IN EFFECT (the project's keys the
    plot uses and any written into the spec, ``BaseSource.spec_in_use``; the
    source passes them). None: the spec's own alone."""
    from ..model.compiled import group_spec, reduction_groups

    if derived_keys is not None:
        spec = replace(spec, derived_keys=dict(derived_keys))

    groups = reduction_groups(spec)
    if len(groups) <= 1:
        return _build_group_table(spec, table_for)
    lead = _build_group_table(group_spec(spec, groups, 0), table_for, composed=True)
    overlays: list[LongTable | None] = []
    notes = {name: list(why) for name, why in lead.layer_notes.items()}
    selections = dict(lead.layer_selections)
    for index in range(1, len(groups)):
        names = [layer.name for layer in groups[index]]
        try:
            table = _build_group_table(group_spec(spec, groups, index), table_for, composed=True)
        except ValueError as exc:
            Log.warn("[layers] reduction group %s not loaded: %s", names, exc, layer=LAYER)
            for name in names:
                notes.setdefault(name, []).append(str(exc))
            overlays.append(None)
            continue
        for name, why in table.layer_notes.items():
            notes.setdefault(name, []).extend(why)
        selections.update(table.layer_selections)
        overlays.append(table)
    Log.info(
        "[layers] %d reduction group(s): %s",
        len(groups),
        [[layer.name for layer in group] for group in groups],
        layer=LAYER,
    )
    return replace(lead, layer_notes=notes, layer_selections=selections, overlays=overlays)


def _build_group_table(spec: PlotSpec, table_for: TableFor, *, composed: bool = False) -> LongTable:
    """The stacked table of ``spec``'s drawn layers, ONE reduction group
    (module docstring).

    ``spec.factor_variables`` (groupings) are joined onto every ``value`` /
    ``y`` slot's table by the source; an ``x`` slot carries only its value.
    Raises ``ValueError`` when no drawn layer can be loaded at all, naming
    each layer's reason.
    """
    drawn = slot_rules.drawn_layers(spec.layers)
    if not drawn:
        raise ValueError("This plot has no layer to draw yet. Add one with +.")
    notes: dict[str, list[str]] = {}
    for name, reason in slot_rules.group_problem(spec.layers).items():
        notes.setdefault(name, []).append(reason)

    groupings = _with_colour_grouping(list(spec.factor_variables), drawn)
    built: list[_BuiltLayer] = []
    for layer in drawn:
        if layer.name in notes:
            continue
        try:
            one = _build_layer(layer, table_for, groupings, getattr(spec, "derived_keys", None))
        except ValueError as exc:
            notes.setdefault(layer.name, []).append(str(exc))
            Log.warn("[layers] %s left out: %s", layer.name, exc, layer=LAYER)
            continue
        if built:
            problem = _stack_problem(built[0], one)
            if problem:
                notes.setdefault(layer.name, []).append(problem)
                Log.warn("[layers] %s left out: %s", layer.name, problem, layer=LAYER)
                continue
        if one.notes:
            notes.setdefault(layer.name, []).extend(one.notes)
        built.append(one)

    if not built:
        raise ValueError(
            "No layer could be loaded: "
            + "; ".join(f"{name}: {' '.join(why)}" for name, why in notes.items())
        )
    table = _stack(spec, built, composed=composed)
    table = _attach_axis_lines(spec, table, table_for, notes)
    table = reorder_keys(table, _group_key_order(spec, table, drawn))
    table.layer_notes = notes
    table.layer_selections = {one.layer.name: one.selections for one in built}
    Log.info(
        "[layers] load %s: %d row(s), keys=%s%s",
        [one.layer.name for one in built],
        len(table.frame),
        table.schema_levels,
        f", left out/notes {notes}" if notes else "",
        layer=LAYER,
    )
    return table


def _with_colour_grouping(groupings: list[FactorVariable], drawn: list[Layer]) -> list[FactorVariable]:
    """``groupings`` (the figure's joined variables) plus what ONE reduction
    group's layers are coloured by, when that is a variable or a column
    rather than a schema key: it has to be loaded with the layer's variable
    to be a column of its table (``slots.colour_by_of``, the one reader).
    The layers of one group share their Colour by
    (``compiled.REDUCTION_FIELDS``)."""
    for layer in drawn:
        chosen = slot_rules.colour_by_of(layer)
        if chosen is None or chosen[2] is None:
            continue
        if not any(g.factor_name == chosen[0] for g in groupings):
            Log.info(
                "[partition] %s: colour by %s loaded with the layer's variable",
                layer.name, chosen[1], layer=LAYER,
            )
            return [*groupings, chosen[2]]
    return groupings


def _group_key_order(spec: PlotSpec, table: LongTable, drawn: list[Layer]) -> "list[str] | None":
    """The key order ONE reduction group's table is nested in: the plot's
    own (``PlotSpec.key_order``), with the group's Group by keys nested
    first inside a figure so that the set is a cut
    (``model.partition.nesting_for``, the owner). The plot's order itself
    when the group names no Group by. The layers of one group share their
    Group by (``compiled.REDUCTION_FIELDS``), so the first one's is read."""
    from ..model import partition
    from ..model.levels import ordered_keys

    order = getattr(spec, "key_order", None)
    group_by = next((layer.group_by for layer in drawn if layer.group_by is not None), None)
    group_by = partition.split_set(group_by, spec.roles)
    if group_by is None:
        return order
    figure = ordered_keys(nesting(table), order)
    nested = partition.nesting_for(group_by, figure, spec.figure_level)
    if nested != figure:
        Log.info(
            "[partition] %s: group by %s re-nests %s -> %s",
            [layer.name for layer in drawn], group_by, figure, nested, layer=LAYER,
        )
    return nested


class _BuiltLayer:
    """One layer's rows plus what the stack needs to know about them."""

    def __init__(
        self,
        layer: Layer,
        frame: pd.DataFrame,
        y_table: LongTable,
        x_table: LongTable | None,
        keys: list[str],
        absent: pd.DataFrame | None,
        notes: list[str],
        selections: dict[str, dict[str, str]] | None = None,
    ) -> None:
        self.layer = layer
        self.frame = frame
        self.y_table = y_table
        self.x_table = x_table
        self.keys = keys
        self.absent = absent
        self.notes = notes
        self.selections = selections or {}

    @property
    def y_info(self) -> MeasureInfo:
        return self.y_table.measures[0]


def plotted_variables(spec) -> set[str]:
    """Every variable a drawn layer's slot names."""
    return {
        slot.variable
        for layer in slot_rules.drawn_layers(spec.layers)
        for slot in layer.slots.values()
        if slot.variable
    }


def nesting(table: LongTable) -> list[str]:
    """Everything that can nest a plot of ``table``, outermost first, in its
    DEFAULT order: the schema keys as the dataset orders them, and each
    recorded variable joined in to group by ("Group by…",
    ``PlotSpec.factor_variables``) just ABOVE the deepest key it is recorded
    at. Gender, one value per subject, sits above subject (it groups
    subjects); Side, one value per trial, above trial. That is where a
    grouping variable means something with nothing moved
    (plan-plot-grouping-variables-as-keys)."""
    keys = set(table.schema_levels)
    names = [
        f.name
        for f in table.factors
        if f.depth is not None and not f.is_variant and not f.is_field
    ]
    depths = table.factor_depths
    return sorted(names, key=lambda n: (depths[n], 1 if n in keys else 0, names.index(n)))


def reorder_keys(table: LongTable, order: "list[str] | None") -> LongTable:
    """``table`` nested in a plot's own ``order`` (``PlotSpec.key_order``;
    ``levels.ordered_keys`` is the rule): schema keys AND joined grouping
    variables, each placed by its position in the one list, so a recorded
    categorical variable nests exactly like a schema key. The same object
    when nothing changes (no order and no grouping variable, or an order
    that is the default).

    Everything that sorts keys reads the table (each factor's depth, the
    factor order a fan-out runs in), so re-nesting it here, once, as the
    stack is built, re-nests levels, roles, the collapse chain, the figures'
    order and the exported code together. Every nesting factor gets a depth
    of its own (its position), so no two tie."""
    from ..model.levels import ordered_keys

    default = nesting(table)
    keys = list(table.schema_levels)
    variables = [name for name in default if name not in keys]
    if not order and not variables:
        return table
    after = ordered_keys(default, order)
    new_depth = {name: index + 1 for index, name in enumerate(after)}
    depths = table.factor_depths
    new_keys = [name for name in after if name in keys]
    if new_keys == keys and all(depths.get(name) == depth for name, depth in new_depth.items()):
        return table
    by_name = {info.name: info for info in table.factors}
    placed = {name: replace(by_name[name], depth=new_depth[name]) for name in after}
    # The factor order is the order a fan-out runs in: the nesting factors
    # in their new order, in the places they held.
    in_order = iter(after)
    factors = [placed[next(in_order)] if info.name in placed else info for info in table.factors]
    Log.info(
        "[key_order] plot uses %s (default %s)%s",
        after, default,
        f"; grouping variable(s) {variables}" if variables else "",
        layer=LAYER,
    )
    return replace(table, factors=factors, schema_levels=new_keys)


def select_columns(table: LongTable, slot) -> tuple[LongTable, list[str]]:
    """``table`` (one variable's) cut to the columns ``slot`` draws
    (``Slot.columns``; levels-first plan, Stage 3), and the notes for the
    layer's row. THE one reader of ``Slot.columns``.

    A table-valued variable is one row per column under its field factor
    (``ColName``), so a column selection keeps those rows. The field
    factor's levels become the selected ones (no empty panel for a column
    left out) and the value's shape is re-read from the rows kept: a table
    holding a number in one column and a trace in another is whichever was
    chosen. The same object when the slot names no columns.

    A selected name the variable lacks is left out with a note; none left
    raises, naming the columns it does have. A single-column variable has
    nothing to select from: the selection is ignored, with a note.

    Rows are filtered after the load (no pushdown into the query yet: the
    whole variable is read once and cached, as before)."""
    from ..model.shape import classify_column

    columns = list(getattr(slot, "columns", None) or [])
    if not columns:
        return table, []
    fields = table.field_factors
    if not fields:
        Log.info(
            "[columns] %s has one column: the selection %s changes nothing",
            table.name, columns, layer=LAYER,
        )
        return table, [f"{table.name} has a single column, so its column selection is ignored."]
    field = fields[0]
    have = [str(level) for level in field.levels]
    kept = [column for column in columns if column in have]
    missing = [column for column in columns if column not in have]
    if not kept:
        raise ValueError(
            f"{table.name} has none of the selected column(s) {columns}. "
            f"Its columns: {', '.join(have[:12])}{'…' if len(have) > 12 else ''}."
        )
    frame = table.frame[table.frame[field.name].astype(str).isin(kept)]
    factors = [
        replace(info, levels=[lv for lv in info.levels if str(lv) in kept]) if info.name == field.name else info
        for info in table.factors
    ]
    measures = [
        replace(info, shape=classify_column(frame[info.name])) if info.name in frame.columns else info
        for info in table.measures
    ]
    notes = [f"{table.name} has no column {name!r}: left out." for name in missing]
    Log.info(
        "[columns] %s: %d of %d column(s) %s -> %d row(s), %s%s",
        table.name, len(kept), len(have), kept[:8], len(frame),
        [str(m.shape) for m in measures],
        f"; not in the variable: {missing}" if missing else "",
        layer=LAYER,
    )
    return replace(table, frame=frame, factors=factors, measures=measures), notes


def _build_layer(
    layer: Layer, table_for: TableFor, groupings: list[FactorVariable],
    derived_keys: "dict | None" = None,
) -> _BuiltLayer:
    y_slot = slot_of(layer, "y")
    if y_slot is None:
        raise ValueError(f"{layer.name!r} has no variable on its value slot yet.")
    # Derived keys (the ones in effect, see build_layer_table) are columns
    # of the variable's table from here on (reduce.derived_keys, the owner).
    keyed, key_notes = apply_derived_keys(
        table_for(y_slot.variable, groupings), derived_keys, y_slot.variable
    )
    y_table, column_notes = select_columns(keyed, y_slot)
    column_notes = [*key_notes, *column_notes]
    y = narrow_slot(y_table, y_slot)
    y_value = y_table.measure_names[0]
    _refuse_reserved(y.frame, y_value, y_slot.variable)
    frame = y.frame.rename(columns={y_value: Y_MEASURE})
    keys = [key for key in y_table.schema_levels if key in frame.columns]
    notes = [*column_notes, *y.notes]
    y_name = "y" if slot_of(layer, "x") is not None else slot_rules.VALUE_SLOT
    selections = {y_name: y.selection}
    absent_parts = [
        _labelled(y_table.absent, layer.name, ABSENT_NO_RECORD),
        _labelled(y.not_run, layer.name, ABSENT_NOT_RUN),
    ]

    x_table = None
    x_slot = slot_of(layer, "x")
    if layer.kind in slot_rules.XY_KINDS:
        if x_slot is None:
            raise ValueError(f"{layer.name!r} has no variable on x yet.")
        x_table = table_for(x_slot.variable, [])
        for side, table in (("y", y_table), ("x", x_table)):
            if table.field_factors:
                raise ValueError(
                    f"{table.name!r} ({side}) stores one value per field "
                    f"({table.field_factors[0].name}), so it has no single value "
                    f"to pair. Plot it on its own, or save the field you want as "
                    f"its own variable."
                )
        x = narrow_slot(x_table, x_slot)
        notes.extend(x.notes)
        selections[slot_rules.X_SLOT] = x.selection
        x_keys = [key for key in x_table.schema_levels if key in x.frame.columns]
        coarse, fine = sorted((keys, x_keys), key=len)
        if not joinable(keys, x_keys):
            raise ValueError(
                f"{y_slot.variable} (keys {keys}) and {x_slot.variable} (keys "
                f"{x_keys}) share no location to pair their values on."
            )
        x_value = x_table.measure_names[0]
        _refuse_reserved(x.frame, x_value, x_slot.variable)
        x_frame = x.frame[[*x_keys, x_value]].rename(columns={x_value: X_MEASURE})
        if not coarse:
            # No schema keys (a flat CSV / DataFrame): both slots are columns
            # of the SAME rows, so they pair row by row.
            if not y.frame.index.equals(x.frame.index):
                raise ValueError(
                    f"{y_slot.variable} and {x_slot.variable} have no schema keys "
                    f"to pair their values on, and are not columns of the same rows."
                )
            frame = frame.join(x_frame[[X_MEASURE]], how="inner")
            Log.debug("[layers] %s: paired row by row (no schema keys)", layer.name, layer=LAYER)
        elif coarse == x_keys:
            # x is coarser (or equal): one x per y row, broadcast down.
            frame = frame.merge(_one_per(x_frame, coarse, x_slot.variable), on=coarse, how="inner")
        else:
            # y is coarser: every x row takes its location's y.
            y_cols = [c for c in frame.columns if c not in x_frame.columns or c in coarse]
            frame = x_frame.merge(frame[y_cols], on=coarse, how="inner")
            keys = x_keys
        Log.debug(
            "[layers] %s: %s(%s) x %s(%s) on %s -> %d row(s)",
            layer.name, y_slot.variable, keys, x_slot.variable, x_keys, coarse,
            len(frame), layer=LAYER,
        )
        absent_parts += [
            _labelled(x_table.absent, layer.name, ABSENT_NO_RECORD),
            _labelled(x.not_run, layer.name, ABSENT_NOT_RUN),
        ]

    frame = frame.copy()
    frame[LAYER_FACTOR] = layer.name
    parts = [part for part in absent_parts if part is not None and len(part)]
    absent = pd.concat(parts, ignore_index=True, sort=False) if parts else None
    return _BuiltLayer(layer, frame, y_table, x_table, keys, absent, notes, selections)


def is_layer_table(table: LongTable) -> bool:
    """Whether ``table`` is already a stack of layers (built here): it has
    the stack's value column or its ``Layer`` column."""
    return Y_MEASURE in table.measure_names or LAYER_FACTOR in table.frame.columns


def ensure_layer_table(spec, table: LongTable) -> LongTable:
    """``table`` itself when it is already stacked (:func:`is_layer_table`),
    the spec draws nothing, or the spec's value column is one of the table's
    own (it was compiled for this table); else the stack of ``spec``'s layers built from it,
    its measure columns being the variables the slots name (one implicit
    variant per column, like a CSV; variant factors still narrow). What lets
    a library caller pass a variable's own table to ``resolve``."""
    if is_layer_table(table) or not slot_rules.drawn_layers(spec.layers):
        return table
    if spec.y_measure is not None and spec.y_measure in table.measure_names:
        # The spec already reads this table's own column (a custom type's
        # per-input spec, ``export.custom._input_spec``): nothing to stack.
        return table
    import weakref

    from ..sources.frame import DataFrameSource

    # One source per passed table, so the same table and spec stack to the
    # SAME object (resolve's plan cache keys on table identity: a fresh stack
    # per call re-planned every time). Held for the table's lifetime only.
    entry = _SOURCES.get(id(table))
    if entry is None or entry[0]() is not table:
        source = DataFrameSource(table)
        # The dict is bound into the callback: at interpreter exit the module
        # global may already be None when the last tables are collected.
        _SOURCES[id(table)] = (
            weakref.ref(table, lambda _, key=id(table), memo=_SOURCES: memo.pop(key, None)),
            source,
        )
    else:
        source = entry[1]
    Log.debug(
        "[layers] stacking %r for %s (a variable's own table was passed)",
        table.name, [layer.name for layer in spec.layers], layer=LAYER,
    )
    # Stacked from the user's spec (a compiled one has dropped the filters on
    # plotted variables, which apply as the slots load).
    try:
        return source.layer_table(getattr(spec, "source", None) or spec)
    except ValueError as exc:
        # A spec outlives the table it was written against: no layer loads
        # from this one. Handed back as is; `roles.validate` refuses it with
        # the variables' names, a predicate (`cell_collapses`) answers no.
        Log.warn("[layers] %r cannot be stacked for this spec: %s", table.name, exc, layer=LAYER)
        from dataclasses import replace as _replace

        # The reason travels with the table: `roles.validate` quotes it.
        return _replace(table, layer_notes={**table.layer_notes, "": [str(exc)]})


#: ``id(table) -> (weakref to it, its DataFrameSource)``: :func:`ensure_layer_table`'s memo.
_SOURCES: dict[int, tuple] = {}


def _attach_axis_lines(
    spec: PlotSpec, table: LongTable, table_for: TableFor, notes: dict[str, list[str]]
) -> LongTable:
    """``table`` with every axis-line layer's variable joined on (module
    docstring). A layer that cannot be loaded is noted, never fatal.

    What one layer's lines are (plan-axis-line-columns-events-colour):

    * the ONE column its slot selects of a table-valued variable
      (``select_columns``; several columns left is refused, naming them);
    * one value per record, or a 1-D list of event positions per record;
    * a variable recorded FINER than the rows it is drawn on (a per-cycle
      heel strike on a per-trial trace) is gathered into one list of events
      per row, so every record draws a line;
    * each event carries a colour label when the layer is coloured by a
      factor of its own (``slots.colour_by_of``; ``reference.colour_column``).
    """

    from ..model.shape import Shape
    from .reference import join_reference

    for layer in spec.layers:
        if not slot_rules.is_axis_line(layer) or layer.name in notes:
            continue
        slot = layer.slots.get(slot_rules.VALUE_SLOT)
        if slot is None:
            notes.setdefault(layer.name, []).append(f"{layer.name!r} has no variable yet.")
            continue
        own_notes: list[str] = []
        try:
            loaded, colour = _load_axis_line(layer, slot, table_for, own_notes)
            loaded, key_notes = apply_derived_keys(
                loaded, getattr(spec, "derived_keys", None), slot.variable
            )
            own_notes += key_notes
            own, column_notes = select_columns(loaded, slot)
            narrowed = narrow_slot(own, slot)
        except ValueError as exc:
            notes.setdefault(layer.name, []).append(str(exc))
            Log.warn("[layers] axis line %s not loaded: %s", layer.name, exc, layer=LAYER)
            continue
        own_notes += [*column_notes, *narrowed.notes]
        if own_notes:
            notes.setdefault(layer.name, []).extend(own_notes)
        value = own.measure_names[0]
        frame = narrowed.frame
        Log.debug(
            "[layers] axis line %s: columns=%s -> %d row(s) of %s, colour by %s",
            layer.name, list(slot.columns or []) or "all", len(frame), value, colour, layer=LAYER,
        )
        # Keys this variable and the drawn rows BOTH carry by name, beyond
        # the schema's: derived keys (reduce.derived_keys).
        # They place the lines like any key, and a column they single out
        # needs no choosing under Columns.
        placing = [
            f.name for f in own.factors
            if f.derived_from and f.name in frame.columns and f.name in table.frame.columns
        ]
        several = _several_columns(own, frame)
        if several and placing and (
            frame.groupby(placing)[own.field_factors[0].name].nunique().max() == 1
        ):
            Log.debug(
                "[layers] axis line %s: %d columns, one per %s: placed by it",
                layer.name, len(several), placing, layer=LAYER,
            )
            several = []
        if several:
            reason = (
                f"{slot.variable} has {len(several)} columns ({', '.join(several[:6])}"
                f"{'…' if len(several) > 6 else ''}). Pick the one holding the line "
                f"positions under Columns."
            )
            notes.setdefault(layer.name, []).append(reason)
            Log.warn("[layers] axis line %s not drawn: %s", layer.name, reason, layer=LAYER)
            continue
        shape = own.measures[0].shape if own.measures else Shape.SCALAR
        if shape.value not in slot_rules.AXIS_LINE_SHAPES:
            notes.setdefault(layer.name, []).append(
                f"{slot.variable} is neither one number nor one list of numbers per "
                f"record, so it has no lines to draw."
            )
            continue
        if layer.span:
            # Shaded regions: each record's value read as `start, end` pairs
            # HERE, record by record, so records gathered below stay whole
            # (two cycles' masks never run together). reduce.reference owns
            # the reading.
            if shape is not Shape.SERIES_1D:
                notes.setdefault(layer.name, []).append(
                    f"{slot.variable} is one number per record: a shaded region needs a list "
                    f"per record (a true / false value per sample, or start and end positions)."
                )
                continue
            from .reference import spans_of

            frame = frame.copy()
            frame[value] = pd.Series(
                [spans_of(cell, layer.span) for cell in frame[value]], index=frame.index, dtype=object
            )
            Log.info(
                "[layers] shaded regions %s (%s): %s region(s) per record",
                layer.name, layer.span, [len(cell) // 2 for cell in frame[value]][:12], layer=LAYER,
            )
        keys = [key for key in own.schema_levels if key in frame.columns]
        if not keys and not placing:
            # A flat table (CSV / DataFrame) declares no schema keys: its own
            # factor columns that the stacked rows also carry place the lines.
            keys = [
                name for name in own.factor_names
                if name in frame.columns and name in table.frame.columns
            ]
        # The keys the rows it is drawn on are RECORDED at, not every key
        # column they carry: a scidb table has a column for each schema key
        # of the dataset, empty below the variable's own level (a per-trial
        # trace has an all-null `cycle`), and joining on that matches nothing.
        drawn_on = [key for key in table.schema_levels if key in table.frame.columns]
        shared = [key for key in keys if key in (drawn_on or list(table.frame.columns))]
        keys, shared = [*keys, *placing], [*shared, *placing]
        if not keys and len(frame) == 1:
            # One record for the whole dataset: on every row (join_reference).
            values = frame[[value]].rename(columns={value: slot.variable})
            table = join_reference(table, slot.variable, [], values, vector=shape is Shape.SERIES_1D)
            Log.info("[layers] axis line %s: %s joined (whole dataset)", layer.name, slot.variable, layer=LAYER)
            continue
        if not shared:
            notes.setdefault(layer.name, []).append(
                f"{slot.variable} shares no key with the other layers to place its lines by."
            )
            continue
        finer = [key for key in keys if key not in shared]
        if colour is not None and colour not in frame.columns:
            have = [name for name in own.factor_names if name in frame.columns]
            notes.setdefault(layer.name, []).append(
                f"{slot.variable} has no {colour!r} to colour its lines by (it has "
                f"{', '.join(have)}): drawn uncoloured."
            )
            Log.warn("[layers] axis line %s: no %r column, drawn uncoloured", layer.name, colour, layer=LAYER)
            colour = None
        if colour is not None and frame[colour].isna().all():
            # A schema key below the variable's own level: the column is
            # there (every key of the dataset is) and holds nothing.
            notes.setdefault(layer.name, []).append(
                f"{slot.variable} is not recorded per {colour}, so its lines have no "
                f"{colour} to be coloured by: drawn uncoloured."
            )
            Log.warn("[layers] axis line %s: %r is empty, drawn uncoloured", layer.name, colour, layer=LAYER)
            colour = None
        labels = None
        vector = shape is Shape.SERIES_1D
        if finer or colour is not None:
            # One list of events per row the lines are drawn on: every finer
            # record's value(s), each with its colour label.
            values = _gather_events(frame, shared, value, colour)
            labels = _LABELS if colour is not None else None
            vector = True
            Log.info(
                "[layers] axis line %s: gathered %d record(s) per %s into up to %d event(s) per %s%s",
                layer.name, len(frame), keys, max((len(c) for c in values[value]), default=0), shared,
                f", coloured by {colour}" if colour is not None else "", layer=LAYER,
            )
        else:
            values = frame[[*shared, value]]
        if vector:
            too_many = _too_many_events(values[value], slot.variable)
            if too_many:
                notes.setdefault(layer.name, []).append(too_many)
                Log.warn("[layers] axis line %s not drawn: %s", layer.name, too_many, layer=LAYER)
                continue
        values = values.rename(columns={value: slot.variable})
        # A 1-D variable is a list of event positions per record: one line
        # each (plan-plot-per-layer-reduction, Stage 5; reduce.reference).
        table = join_reference(table, slot.variable, shared, values, vector=vector, labels=labels)
        Log.info("[layers] axis line %s: %s joined", layer.name, slot.variable, layer=LAYER)
    return table


#: The gathered frame's colour-label column (:func:`_gather_events`).
_LABELS = "__labels"


def _load_axis_line(
    layer: Layer, slot, table_for: TableFor, notes: list[str]
) -> "tuple[LongTable, str | None]":
    """An axis line's variable, loaded with what colours it, and the colour
    column's name (None: not coloured by a factor of its own). A colour
    variable that cannot be attached is a note; the lines still load."""
    chosen = slot_rules.colour_by_of(layer)
    if chosen is None:
        return table_for(slot.variable, []), None
    factor, label, grouping = chosen
    if grouping is None:
        return table_for(slot.variable, []), factor
    try:
        return table_for(slot.variable, [grouping]), factor
    except ValueError as exc:
        notes.append(f"Not coloured by {label}: {exc}")
        Log.warn("[layers] axis line %s not coloured by %s: %s", layer.name, label, exc, layer=LAYER)
        return table_for(slot.variable, []), None


def _several_columns(own: LongTable, frame: pd.DataFrame) -> list[str]:
    """The columns of a table-valued variable still in ``frame`` when there
    is more than one (an axis line draws ONE column's values), else []."""
    for field in own.field_factors:
        if field.name in frame.columns:
            present = list(dict.fromkeys(frame[field.name].astype(str)))
            if len(present) > 1:
                return present
    return []


def _gather_events(
    frame: pd.DataFrame, shared: list[str], value: str, colour: str | None
) -> pd.DataFrame:
    """One row per location of ``shared``: ``value`` a float array of every
    record's value(s) there, in the frame's order, and (``colour``)
    :data:`_LABELS` a tuple of each event's colour label, parallel to it."""
    import numpy as np

    rows: list[dict] = []
    for key, group in frame.groupby([frame[k].astype(str) for k in shared], sort=False, dropna=False):
        key = key if isinstance(key, tuple) else (key,)
        positions: list[float] = []
        labels: list[str | None] = []
        cells = group[value]
        names = group[colour] if colour is not None else [None] * len(group)
        for cell, name in zip(cells, names):
            try:
                found = np.atleast_1d(np.asarray(cell, dtype=float)).ravel()
            except (TypeError, ValueError):
                continue
            found = found[~np.isnan(found)]
            positions.extend(float(v) for v in found)
            labels.extend([None if pd.isna(name) else str(name)] * len(found))
        row = dict(zip(shared, key))
        row[value] = np.asarray(positions, dtype=float)
        if colour is not None:
            row[_LABELS] = tuple(labels)
        rows.append(row)
    columns = [*shared, value, *([_LABELS] if colour is not None else [])]
    out = pd.DataFrame(rows, columns=columns)
    out[value] = out[value].astype(object)
    return out


def _too_many_events(cells: pd.Series, variable: str) -> str | None:
    """Why ``variable`` cannot be drawn as event lines, or None: a record
    holding more than ``slots.MAX_EVENT_LINES`` values is a trace, not a
    list of events (one line each would be thousands of lines)."""
    longest = max((len(c) for c in cells if hasattr(c, "__len__") and not isinstance(c, str)), default=0)
    Log.debug(
        "[layers] axis line %s: longest record holds %d value(s) (cap %d)",
        variable, longest, slot_rules.MAX_EVENT_LINES, layer=LAYER,
    )
    if longest <= slot_rules.MAX_EVENT_LINES:
        return None
    return (
        f"{variable} holds up to {longest} values per record; event lines draw at most "
        f"{slot_rules.MAX_EVENT_LINES} per record. To draw it as a trace, add it as a Line layer."
    )


def _refuse_reserved(frame: pd.DataFrame, value: str, variable: str) -> None:
    """Refuse a variable whose rows already carry a column named like the
    stack's own (``y``, ``x``, ``Layer``) other than its value: renaming
    onto it would silently overwrite a key or a grouping."""
    clash = [c for c in (Y_MEASURE, X_MEASURE, LAYER_FACTOR) if c in frame.columns and c != value]
    if clash:
        raise ValueError(
            f"{variable} has its own column(s) {clash}, which a layered plot uses "
            f"for every layer's values. Rename that key or column to plot it."
        )


def _one_per(frame: pd.DataFrame, keys: list[str], variable: str) -> pd.DataFrame:
    """``frame`` with one row per location: a narrowed slot has one record
    per location, so a duplicate is a data problem, logged and the first kept
    rather than silently multiplying every y row."""
    duplicated = frame.duplicated(subset=keys, keep="first") if keys else frame.index.duplicated()
    if duplicated.any():
        Log.warn(
            "[layers] %s has %d location(s) with more than one record after "
            "narrowing to one variant — pairing the first",
            variable, int(duplicated.sum()), layer=LAYER,
        )
        return frame[~duplicated]
    return frame


def _labelled(locations: pd.DataFrame | None, layer: str, reason: str) -> pd.DataFrame | None:
    if locations is None or not len(locations):
        return None
    out = locations.copy()
    out[LAYER_FACTOR] = layer
    out[ABSENT_REASON] = reason
    return out


def _stack_problem(lead: _BuiltLayer, other: _BuiltLayer) -> str | None:
    """Why ``other`` cannot stack under ``lead``'s rows, or None."""
    if other.y_info.shape != lead.y_info.shape:
        return (
            f"{other.layer.name!r} holds {other.y_info.shape} values and "
            f"{lead.layer.name!r} {lead.y_info.shape}; one figure's rows must be "
            f"the same kind of value."
        )
    if other.keys != lead.keys:
        return (
            f"{other.layer.name!r} is recorded per {other.keys or 'dataset'} and "
            f"{lead.layer.name!r} per {lead.keys or 'dataset'}; stacking them "
            f"would count one observation as several. Plot them separately."
        )
    return None


def _stack(spec: PlotSpec, built: list[_BuiltLayer], *, composed: bool = False) -> LongTable:
    lead = built[0]
    frame = pd.concat([one.frame for one in built], ignore_index=True, sort=False)

    infos: dict[str, FactorInfo] = {}
    for one in built:
        for table in (one.y_table, one.x_table):
            if table is None:
                continue
            for info in table.factors:
                if info.is_variant or info.name not in frame.columns:
                    continue
                if info.name in infos:
                    known = infos[info.name]
                    extra = [lv for lv in info.levels if lv not in known.levels]
                    if extra:
                        infos[info.name] = replace(known, levels=[*known.levels, *extra])
                else:
                    infos[info.name] = info
    names = [one.layer.name for one in built]
    # One group of several (reduce.compose): its Layer factor is declared
    # even with one level, so the layer is coloured and panelled like every
    # other layer of the figure.
    if len(names) > 1 or composed:
        # A variant factor: never averaged (`roles.validate`), coloured by
        # default (`roles.complete_assignment`). Declared only for two or more
        # layers: one layer's table looks exactly like its variable's, so no
        # one-level `Layer` takes a role or names a figure. The column is
        # kept either way (Save data, `absent`).
        infos[LAYER_FACTOR] = FactorInfo(name=LAYER_FACTOR, levels=names, is_variant=True)

    measures = [
        replace(
            lead.y_info,
            name=Y_MEASURE,
            label=variable_text(spec, "y"),
            unit=_shared([one.y_info.unit for one in built]),
            levels=_merged([one.y_info.levels for one in built]),
        )
    ]
    if lead.x_table is not None:
        x_infos = [one.x_table.measures[0] for one in built if one.x_table is not None]
        measures.append(
            replace(
                x_infos[0],
                name=X_MEASURE,
                label=variable_text(spec, "x"),
                unit=_shared([info.unit for info in x_infos]),
                # x keeps ITS OWN level: a subject-level Mass broadcast onto
                # trial rows is still a subject-level variable
                # (`LongTable.measure_level`).
            )
        )
    absent_parts = [one.absent for one in built if one.absent is not None]
    lead_table = lead.y_table
    return LongTable(
        frame=frame,
        factors=list(infos.values()),
        measures=measures,
        index_column=lead_table.index_column,
        name=spec.display_name(),
        schema_levels=list(lead.keys),
        absent=pd.concat(absent_parts, ignore_index=True, sort=False) if absent_parts else None,
        cell_nans=lead_table.cell_nans,
        reducer=lead_table.reducer,
        aliases_source=lead_table.aliases_source,
        units_source=lead_table.units_source,
        colors_source=lead_table.colors_source,
    )


def _shared(values: list) -> object:
    """The one value every layer agrees on, else None (an axis unit shown
    for two variables only when it is true of both)."""
    distinct = {value for value in values}
    return values[0] if len(distinct) == 1 else None


def _merged(level_lists: list[list]) -> list:
    out: list = []
    for levels in level_lists:
        out.extend(level for level in levels if level not in out)
    return out


__all__ = [
    "ABSENT_NOT_RUN",
    "ABSENT_NO_RECORD",
    "ABSENT_REASON",
    "build_layer_table",
    "join_kind",
    "joinable",
]
