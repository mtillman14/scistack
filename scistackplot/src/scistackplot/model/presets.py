"""
Plot presets: a figure's settings with the data taken out, applied to any
variable.

A **saved plot** is settings + data for ONE variable. A **preset** is the same
settings minus everything that belongs to the variable being plotted, so
"draw StepWidth the way I drew StepLength" is one click.

What counts as "the data" is decided **once**, in :data:`FIELD_CLASSES`. The
same table is read when a preset is made (:func:`make_template` strips) and
when it is applied (:func:`apply_preset` takes those settings from the target
panel), so the two can never disagree about which settings a preset owns
(CLAUDE.md NOTE 4). Every ``PlotSpec`` field must be classified there:
``scistackplot/tests/test_presets.py`` fails on a field nobody classified.

Applying is the saved-plot salvage path, not new logic:

1. :func:`~scistackplot.model.restore.restore_spec` reads the template, so a preset
   saved by an older build still applies (salvage, never migrate);
2. the layer template (the lead layer's settings) is given to every layer
   of the target that can take it; each keeps its own slots, name, panel and
   colour (:func:`_layers_from_template`);
3. columns of the plotted variable used as groupings (``Gait.Side``) are
   rebased onto the target's lead variable, and dropped with a note if it
   has no such column;
4. :func:`~scistackplot.model.restore.reconcile` checks the result against the
   target's data;
5. a kind a layer cannot draw falls back, with a note naming the layer.

See ``docs/claude/plot-presets.md`` and ``.claude/plan-plot-presets.md``.
"""

from __future__ import annotations

import copy
from dataclasses import fields, replace
from enum import Enum
from typing import TYPE_CHECKING, Any, Callable, Sequence

from scistacklog import Log

from ..reduce.panels import PanelOverride
from .restore import NoteKind, Restored, RestoreNote, reconcile, restore_spec
from .spec import (
    CategoricalOptions,
    HistogramOptions,
    Layer,
    PlotKind,
    PlotSpec,
    StyleOptions,
    YAxis,
)
from .table import LongTable

if TYPE_CHECKING:
    from ..export.custom import CustomSignature

LAYER = "scistackplot"


class FieldClass(str, Enum):
    """Who a setting belongs to when a preset moves between variables."""

    #: The variable itself: never stored, always the target's.
    DATA = "data"
    #: Text and limits written for one variable's units and meaning (title,
    #: y label, y limits). Never stored, always the target's (user, 2026-10-06).
    VARIABLE_TEXT = "variable_text"
    #: Stored, then pointed at the target variable (own-column groupings).
    REBASED = "rebased"
    #: Stored and applied as-is, then checked against the target's data.
    TEMPLATE = "template"

    def __str__(self) -> str:
        return self.value


_D, _V, _R, _T = (
    FieldClass.DATA,
    FieldClass.VARIABLE_TEXT,
    FieldClass.REBASED,
    FieldClass.TEMPLATE,
)

#: THE classification. ``a.b`` is field ``b`` of the block ``a``; ``a[].b`` is
#: field ``b`` of every entry of the list ``a``; ``layers[].a.b`` is a layer
#: block's field. A block listed by its own name is classified as a whole.
#:
#: A preset is the whole-plot settings plus ONE layer template (user,
#: 2026-12-09): the TEMPLATE fields under ``layers[]`` are stored from the
#: plot's first layer and given to every layer of the target that can take
#: them (same stack group, slots fit). What a layer draws FROM and what names it
#: (slots, name, panel, its own colour) is the target's.
FIELD_CLASSES: dict[str, FieldClass] = {
    "name": _D,
    # Like `roles`: a way of laying out the keys, applied to any data and
    # checked against its keys (a level it lacks iterates everything).
    "figure_level": _T,
    "mark_level": _T,
    "key_order": _T,
    "figure_by": _T,
    "roles": _T,
    "groups": _T,
    "color": _T,
    # Whether the project's figure hooks run: a way of drawing.
    "hooks": _T,
    "show_missing_levels": _T,
    "time_zone": _T,
    "facet": _T,
    "y_axis.scope": _T,
    "y_axis.minimum": _V,
    "y_axis.maximum": _V,
    "style.palette": _T,
    "style.width": _T,
    "style.height": _T,
    "style.text": _T,
    "style.log_x": _T,
    "style.log_y": _T,
    "style.title": _V,
    # Template, as before layers (D2, user 2026-10-06, names only the title,
    # y label and y limits): on a categorical x it names the schema keys. An
    # x–y layer's x label is variable text too; open question (2026-12-09).
    "style.x_label": _T,
    "style.y_label": _V,
    "style.hide_legend_ticks": _T,
    "style.tick_rotation": _T,
    "style.tick_every": _T,
    "style.y_titles": _T,
    "style.legend": _T,
    "style.legend_panel": _T,
    "style.not_plotted_note": _T,
    # A plotted variable's OWN alias entry is variable text; every other
    # entry (schema keys, levels, other variables) is template. Handled by
    # `_strip` / `_take_from_target` under the pseudo-path below.
    "aliases": _T,
    "aliases[<plotted variable>]": _V,
    "colors": _T,
    "panel_overrides[].match": _T,
    "panel_overrides[].y_minimum": _V,
    "panel_overrides[].y_maximum": _V,
    "panel_overrides[].y_label": _V,
    "panel_overrides[].y_label_hidden": _T,
    "difference_bars": _T,
    "stat_marks": _T,
    # Handed in per resolve, never stored: no preset carries it.
    "derived": _D,
    "filters": _T,
    "location_filter": _T,
    "factor_variables": _R,
    # Names the target's own keys and columns: the target's, never the preset's.
    # Names keys of the project, like the roles that place them.
    "uses": _T,
    "set_aside": _T,
    "derived_keys": _T,
    # Names keys read from the target's own columns, like derived_keys.
    "key_matches": _T,
    # ---- the layer template -------------------------------------------------
    "layers[].name": _D,
    "layers[].slots": _D,
    # Shares another layer's panel BY NAME: the target's own arrangement.
    "layers[].panel": _D,
    # Which layers are shown is the target's own arrangement: a template
    # must not hide or reveal a layer.
    "layers[].visible": _D,
    # Names one of the TARGET's schema keys: its own data arrangement.
    "layers[].level": _D,
    # Names keys of the TARGET's own data, like the level it replaces.
    "layers[].group_by": _D,
    # A layer's own row filter names keys and levels of ITS data, like the
    # figure's filters: it stays with the variable.
    "layers[].where": _D,
    # A layer's own colour belongs to that layer; one template colour given
    # to every layer would paint them all alike.
    "layers[].colour": _D,
    # Names a key or variable of the TARGET's own data.
    "layers[].colour_by": _D,
    "layers[].kind": _T,
    # The plot type and its options are a way of DRAWING, like the kind
    # (.claude/plan-plot-types-first-class.md); `_fit_plot_type` checks the
    # target layer can take them.
    "layers[].custom": _T,
    "layers[].axis": _T,
    "layers[].span": _T,
    "layers[].line_weight": _T,
    "layers[].sample_weight": _T,
    "layers[].marker_size": _T,
    "layers[].alpha": _T,
    "layers[].cell_statistic": _T,
    # The index column is the variable's own.
    "layers[].index_column": _D,
    "layers[].aggregate": _T,
    "layers[].show_sample": _T,
    "layers[].join_sample": _T,
    "layers[].sample_color": _T,
    "layers[].sample_in_legend": _T,
    "layers[].comparison": _T,
    "layers[].summary": _T,
    "layers[].shade": _T,
    # A bin width and range are in the variable's own units, like the y
    # limits: the target's, never carried over.
    "layers[].histogram.bins": _T,
    "layers[].histogram.bin_count": _T,
    "layers[].histogram.bin_width": _V,
    "layers[].histogram.range_min": _V,
    "layers[].histogram.range_max": _V,
    # Single-value bars are values of the variable (e.g. 0): the target's.
    "layers[].histogram.exact_values": _V,
    "layers[].histogram.stat": _T,
    "layers[].histogram.multiple": _T,
    "layers[].histogram.show_nan": _T,
    "layers[].kde": _T,
    "layers[].regression": _T,
    # The level name is the variable's own text, like a bin width.
    "layers[].categorical.stat": _T,
    "layers[].categorical.level": _V,
    "layers[].bar": _T,
}

#: Blocks classified field by field rather than as a whole.
_SPLIT_BLOCKS: dict[str, type] = {
    "y_axis": YAxis,
    "style": StyleOptions,
    "panel_overrides[]": PanelOverride,
    "layers[]": Layer,
    "layers[].histogram": HistogramOptions,
    "layers[].categorical": CategoricalOptions,
}

#: Stands in for a plotted variable in a stored own-column grouping, so a
#: template never names the variable it was made on.
MEASURE_PLACEHOLDER = "<measure>"


def _expected(cls: type, prefix: str = "") -> set[str]:
    """Every classifiable path under ``cls``: a split block's fields one by
    one, everything else whole."""
    out: set[str] = set()
    for f in fields(cls):
        if not f.init:
            continue
        path = f"{prefix}{f.name}"
        if path in _SPLIT_BLOCKS:
            out.update(_expected(_SPLIT_BLOCKS[path], f"{path}."))
        elif f"{path}[]" in _SPLIT_BLOCKS:
            out.update(_expected(_SPLIT_BLOCKS[f"{path}[]"], f"{path}[]."))
        else:
            out.add(path)
    return out


def unclassified_fields() -> tuple[list[str], list[str]]:
    """``(missing, stale)``: spec fields :data:`FIELD_CLASSES` does not
    classify, and entries naming a field the spec no longer has.

    The guard behind "every field has an owner"; a new ``PlotSpec`` or
    ``Layer`` field fails ``test_every_spec_field_is_classified`` until it is
    placed.
    """
    expected = _expected(PlotSpec)
    known = {path for path in FIELD_CLASSES if "<" not in path}
    return sorted(expected - known), sorted(known - expected)


def _paths(*classes: FieldClass) -> list[str]:
    return [path for path, cls in FIELD_CLASSES.items() if cls in classes]


# ---------------------------------------------------------------------------
# Making a template
# ---------------------------------------------------------------------------


#: A custom layer template's slot NAMES (its function's data parameters, in
#: order), kept so applying it can put the target's variables on them. Never
#: a variable: those are DATA. Template-only, popped before restore.
SLOT_NAMES_KEY = "slot_names"


def _plotted(spec: PlotSpec) -> list[str]:
    """Every variable a layer's slot names, in layer order, each once."""
    seen: list[str] = []
    for layer in spec.layers:
        for slot in layer.slots.values():
            if slot.variable and slot.variable not in seen:
                seen.append(slot.variable)
    return seen


def _lead_variable(spec: PlotSpec) -> str | None:
    """The variable an own-column grouping is rebased onto: the lead layer's
    value (its ``value``/``y`` slot, a plot type's first input)."""
    from .compiled import lead_layer, slot_of

    lead = lead_layer(spec)
    slot = slot_of(lead, "y") if lead is not None else None
    return slot.variable if slot is not None else None


def make_template(spec: PlotSpec) -> dict:
    """*spec* as a preset template: its settings with the variables taken out.

    The result is a plain dict in ``PlotSpec.to_dict`` form: the whole-plot
    settings, and ONE layer (the lead's settings, the layer template), minus
    every DATA and VARIABLE_TEXT setting; own-column groupings point at
    :data:`MEASURE_PLACEHOLDER`.
    """
    from .compiled import lead_layer

    raw = spec.to_dict()
    lead = lead_layer(spec)
    if lead is not None:
        layer = lead.to_dict()
        if lead.kind is PlotKind.CUSTOM:
            layer[SLOT_NAMES_KEY] = list(lead.slots)
        raw["layers"] = [layer]
    else:
        raw["layers"] = []
    raw = _strip(raw, _plotted(spec))
    Log.info(
        "[preset] template made from %s (layer template from %s): %d setting(s) "
        "kept; %s left with the variable",
        spec.display_name(),
        lead.name if lead is not None else "no layer",
        len(raw),
        ", ".join(_paths(_D, _V)),
        layer=LAYER,
    )
    return raw


def _strip(raw: dict, variables: list[str]) -> dict:
    """Remove DATA and VARIABLE_TEXT settings from a spec dict, in place.

    *variables* are the ones the dict was drawn for, or empty for a stored
    template (which is stripped again on apply, so a setting reclassified
    since the preset was saved is still left with the variable).
    """
    layers = raw.get("layers")
    if isinstance(layers, list):
        # One layer template; a stored one with more is read as its first.
        raw["layers"] = [entry for entry in layers[:1] if isinstance(entry, dict)]
    for path in _paths(_D, _V):
        if "<" in path:
            continue
        _pop_path(raw, path)

    overrides = raw.get("panel_overrides")
    if isinstance(overrides, list):
        raw["panel_overrides"] = [
            entry
            for entry in overrides
            if not (isinstance(entry, dict) and set(entry) <= {"match"})
        ]

    aliases = raw.get("aliases")
    if isinstance(aliases, dict):
        for variable in variables:
            aliases.pop(variable, None)

    groupings = raw.get("factor_variables")
    if isinstance(groupings, list):
        for entry in groupings:
            if (
                isinstance(entry, dict)
                and entry.get("variable") in variables
                and entry.get("column")
            ):
                entry["variable"] = MEASURE_PLACEHOLDER
                # The variable's own variant decides which record a carried
                # label comes from; a pin here would be the old variable's.
                entry["variant"] = {}
    return raw


def _pop_path(raw: dict, path: str) -> None:
    if "[]." in path:
        block, key = path.split("[].", 1)
        entries = raw.get(block)
        if isinstance(entries, list):
            for entry in entries:
                if isinstance(entry, dict):
                    _pop_path(entry, key)
        return
    if "." in path:
        block, key = path.split(".", 1)
        sub = raw.get(block)
        if isinstance(sub, dict):
            sub.pop(key, None)
        return
    raw.pop(path, None)


# ---------------------------------------------------------------------------
# Applying a template
# ---------------------------------------------------------------------------


def apply_preset(
    template: Any,
    target: PlotSpec,
    *,
    table: LongTable | None = None,
    table_for: Callable[[PlotSpec], LongTable] | None = None,
    name: str | None = None,
    plot_types: "Sequence[CustomSignature] | None" = None,
) -> Restored:
    """*target*'s layers drawn with *template*'s settings.

    *target* is the panel's current spec. Its DATA and VARIABLE_TEXT settings
    are kept (each layer's slots, name, panel and colour among them); every
    other setting comes from the template (the preset replaces them all, user
    decision 2026-10-06), its layer template given to every layer that can
    take it (:func:`_layers_from_template`).

    *plot_types* are the project's plot types (`custom.inspect_function` of
    each). A layer drawn by a plot type is checked against them: found by
    `custom.find_plot_type`, then judged by `custom.plot_type_problem`.
    Without them a plot type is kept unchecked.

    Pass *table* (the target's stacked ``LongTable``) or *table_for* (a loader
    taking the applied spec, as for saved plots) to check the result against
    the target's data. Without either, the spec is only restored. *name* is
    for the log.

    Never raises for a drifted or mismatched template: what did not carry
    over comes back as notes.
    """
    label = name or "<preset>"
    notes: list[RestoreNote] = []
    if not isinstance(template, dict):
        notes.append(
            RestoreNote(
                "",
                NoteKind.INVALID_VALUE,
                f"the preset's settings are not a table "
                f"({type(template).__name__}); nothing was applied",
            )
        )
        template = {}

    raw = _strip(copy.deepcopy(template), [])
    stored = raw.pop("layers", None)
    layer_template = stored[0] if isinstance(stored, list) and stored else None
    _take_from_target(raw, target)
    raw["layers"], layer_notes = _layers_from_template(layer_template, target)
    notes += layer_notes

    restored = restore_spec(raw)
    spec, notes = restored.spec, notes + list(restored.notes)

    if table is None and table_for is not None:
        spec, table, load_notes = _load_table(spec, table_for, label)
        notes += load_notes

    kinds_before = [layer.kind for layer in spec.layers]
    if table is not None:
        reconciled = reconcile(spec, table)
        spec, notes = reconciled.spec, notes + list(reconciled.notes)
        spec, kind_notes = _fit_kinds(spec, table, plot_types)
        notes += kind_notes

    _log_apply(label, spec, kinds_before, notes, checked=table is not None)
    return Restored(spec=spec, notes=notes)


def _settle_custom(layer_template: dict) -> list[RestoreNote]:
    """Make the layer template's kind and plot type agree, in place.

    Both are TEMPLATE (a preset can carry a plot type to any variable).
    ``roles.custom_kind_problem`` refuses a built-in kind naming a function
    and a plot-type kind naming none, so a ``custom`` block beside a built-in
    kind is stale and dropped, and a plot-type kind with no function leaves
    the target's kinds as they are, with a note.
    """
    kind = layer_template.get("kind")
    custom = layer_template.get("custom")
    if kind != str(PlotKind.CUSTOM):
        if custom is not None:
            Log.debug("[preset] dropped a plot type beside the built-in kind %s", kind, layer=LAYER)
            layer_template.pop("custom", None)
        layer_template.pop(SLOT_NAMES_KEY, None)
        return []
    if not (isinstance(custom, dict) and custom.get("function")):
        layer_template.pop("kind", None)
        layer_template.pop("custom", None)
        layer_template.pop(SLOT_NAMES_KEY, None)
        note = RestoreNote(
            "layers[].kind",
            NoteKind.KIND_UNAVAILABLE,
            "the preset names no plot type (it was saved before plot types travelled "
            "with presets); each layer keeps its own kind",
            kind,
        )
        Log.warn("[apply_preset] kind (%s): %s", note.kind, note.message, layer=LAYER)
        return [note]
    # A plot type is not bound to a canvas node.
    custom.pop("node", None)
    return []


def _rekeyed(slots: dict, kind: PlotKind, names: "list[str] | None") -> "dict | None":
    """``slots`` (a layer dict's) for ``kind``: as they are when their names
    are the kind's own (``slots.slots_of``), renamed in order when only the
    names differ (a plot type's parameters <-> ``value``), else None."""
    from .slots import slots_of

    wanted = list(names or ()) if kind is PlotKind.CUSTOM else list(slots_of(kind))
    if not wanted:
        return None
    if set(wanted) == set(slots):
        return dict(slots)
    if len(wanted) == len(slots):
        return dict(zip(wanted, slots.values()))
    return None


def _merged(target_layer: dict, layer_template: dict) -> dict:
    """``target_layer`` with the template's settings: a split block
    (``histogram``, ``categorical``) merges, so its VARIABLE_TEXT fields stay
    the target's."""
    out = dict(target_layer)
    for key, value in layer_template.items():
        if key == SLOT_NAMES_KEY:
            continue
        if isinstance(value, dict) and isinstance(out.get(key), dict) and f"layers[].{key}" in _SPLIT_BLOCKS:
            out[key] = {**out[key], **value}
        else:
            out[key] = value
    return out


def _layers_from_template(
    layer_template: "dict | None", target: PlotSpec
) -> tuple[list[dict], list[RestoreNote]]:
    """The target's layers (dicts) with the layer template applied to each.

    A layer keeps its own slots, name, panel and colour (DATA). It takes the
    template's kind when its slots fit that kind (renamed in order onto a
    plot type's parameters, or back to ``value``); otherwise it keeps its own
    kind, with a note, and takes the rest. Axis lines are left as they are.
    """
    targets = [layer.to_dict() for layer in target.layers]
    if not isinstance(layer_template, dict):
        return targets, []
    notes = _settle_custom(layer_template)
    names = layer_template.get(SLOT_NAMES_KEY)
    out: list[dict] = []
    for index, own in enumerate(targets):
        if own.get("kind") == str(PlotKind.AXIS_LINE):
            out.append(own)
            continue
        merged = _merged(own, layer_template)
        kind_text = layer_template.get("kind")
        if kind_text is None or kind_text == own.get("kind"):
            out.append(merged)
            continue
        try:
            kind = PlotKind(kind_text)
        except ValueError:
            # A drifted template's kind: noted once, every layer keeps its own.
            layer_template.pop("kind", None)
            if not any(n.path == "layers[].kind" for n in notes):
                note = RestoreNote(
                    "layers[].kind",
                    NoteKind.INVALID_VALUE,
                    f"the preset's kind {kind_text!r} is not a kind; each layer keeps its own",
                    kind_text,
                )
                Log.warn("[apply_preset] kind (%s): %s", note.kind, note.message, layer=LAYER)
                notes.append(note)
            merged["kind"] = own.get("kind")
            out.append(merged)
            continue
        slots = _rekeyed(own.get("slots") or {}, kind, names)
        if slots is None:
            merged["kind"] = own.get("kind")
            merged["custom"] = own.get("custom")
            note = RestoreNote(
                f"layers[{index}].kind",
                NoteKind.KIND_UNAVAILABLE,
                f"{own.get('name')!r} has {len(own.get('slots') or {})} slot(s); a "
                f"{kind} draws {', '.join(names or []) if kind is PlotKind.CUSTOM else ', '.join(_slot_names(kind))}, "
                f"so it keeps its {own.get('kind')}",
                kind_text,
            )
            Log.warn("[apply_preset] kind (%s): %s", note.kind, note.message, layer=LAYER)
            notes.append(note)
        else:
            merged["slots"] = slots
            if kind is not PlotKind.CUSTOM:
                merged.pop("custom", None)
        out.append(merged)
    return out, notes


def _slot_names(kind: PlotKind) -> list[str]:
    from .slots import slots_of

    return list(slots_of(kind))


def _with_layer(spec: PlotSpec, index: int, **changes: Any) -> PlotSpec:
    layers = list(spec.layers)
    layers[index] = replace(layers[index], **changes)
    return replace(spec, layers=layers)


def _builtin_fallback(spec: PlotSpec, index: int, table: LongTable) -> "tuple[PlotKind, dict] | None":
    """A built-in kind layer ``index`` can draw instead, with its slots
    renamed for it: the plot's default kind for a lead, else the first
    available kind its slots fit (``capability.layer_summary``)."""
    from .capability import capabilities

    layer = spec.layers[index]
    probe_slots = _rekeyed({k: v for k, v in layer.slots.items()}, PlotKind.POINT, None)
    probe = spec
    if layer.kind is PlotKind.CUSTOM and probe_slots is not None:
        probe = _with_layer(spec, index, kind=PlotKind.POINT, custom=None, slots=probe_slots)
    try:
        caps = capabilities(probe, table)
    except Exception as exc:
        Log.warn("[preset] %s: no fallback kind (%s)", layer.name, exc, layer=LAYER)
        return None
    entries = caps.get("layers") or []
    entry = next((e for e in entries if e.get("name") == layer.name), None)
    candidates = [caps.get("default")] if entry is not None and entry.get("lead") else []
    candidates += [k.get("kind") for k in (entry or {}).get("kinds", []) if k.get("available")]
    for text in candidates:
        if not text:
            continue
        kind = PlotKind(text)
        if kind is PlotKind.CUSTOM:
            continue
        slots = _rekeyed(dict(probe.layers[index].slots), kind, None)
        if slots is not None:
            return kind, slots
    return None


def _fit_plot_type(
    spec: PlotSpec, index: int, table: LongTable, plot_types: "Sequence[CustomSignature]"
) -> tuple[PlotSpec, list[RestoreNote]]:
    """Layer ``index``'s plot type on the target: found among *plot_types*
    and able to draw the target's data, else a built-in kind with a note."""
    from ..export.custom import find_plot_type, plot_type_problem
    from .compiled import Y_MEASURE
    from .roles import complete_roles

    layer = spec.layers[index]
    path = f"layers[{index}].kind"
    by_name = {s.function: s for s in plot_types}
    found, find_note = find_plot_type(layer.custom.function, by_name)
    notes: list[RestoreNote] = []
    if find_note:
        notes.append(RestoreNote(path, NoteKind.KIND_UNAVAILABLE, find_note, layer.custom.function))
    problem = None
    if found is not None:
        if found != layer.custom.function:
            spec = _with_layer(spec, index, custom=replace(layer.custom, function=found))
            layer = spec.layers[index]
        signature = by_name[found]
        try:
            roles = complete_roles(spec, table)
        except Exception:  # roles that do not validate: let the panel say why
            roles = dict(spec.roles)
        value = Y_MEASURE if Y_MEASURE in table.measure_names else table.measure_names[0]
        problem = plot_type_problem(signature, table.shape_of(value), roles)
        if problem is None:
            return spec, notes
    fallback = _builtin_fallback(spec, index, table)
    if fallback is None:
        return spec, notes
    kind, slots = fallback
    if problem is not None:
        note = RestoreNote(
            path,
            NoteKind.KIND_UNAVAILABLE,
            f"{layer.name} cannot be drawn by {by_name[found].label} ({problem}); drawn as {kind}",
            found,
        )
        Log.warn("[apply_preset] kind (%s): %s", note.kind, note.message, layer=LAYER)
        notes.append(note)
    return _with_layer(spec, index, kind=kind, custom=None, slots=slots), notes


def _take_from_target(raw: dict, target: PlotSpec) -> None:
    """Fill *raw* (a stripped template) with *target*'s whole-plot DATA and
    VARIABLE_TEXT settings, and point own-column groupings at its lead
    variable. (Each layer's are kept by :func:`_layers_from_template`.)"""
    source = target.to_dict()
    lead_variable = _lead_variable(target)

    for path in _paths(_D, _V):
        if "<" in path or "[]." in path:
            continue
        if "." in path:
            block, key = path.split(".", 1)
            if key in (source.get(block) or {}):
                raw.setdefault(block, {})
                if isinstance(raw[block], dict):
                    raw[block][key] = source[block][key]
        elif path in source:
            raw[path] = source[path]

    # Per-panel limits and titles: the target's own, matched by panel.
    panel_keys = [
        path.split("[].", 1)[1]
        for path in _paths(_D, _V)
        if path.startswith("panel_overrides[].")
    ]
    for entry in source.get("panel_overrides") or []:
        carried = {key: entry[key] for key in panel_keys if key in entry}
        if not carried:
            continue
        overrides = raw.setdefault("panel_overrides", [])
        twin = next(
            (o for o in overrides if isinstance(o, dict) and o.get("match") == entry.get("match")),
            None,
        )
        if twin is None:
            overrides.append({"match": entry.get("match"), **carried})
        else:
            twin.update(carried)

    for variable in _plotted(target):
        own_alias = (source.get("aliases") or {}).get(variable)
        if own_alias is not None:
            raw.setdefault("aliases", {})
            if isinstance(raw["aliases"], dict):
                raw["aliases"][variable] = own_alias

    for entry in raw.get("factor_variables") or []:
        if isinstance(entry, dict) and entry.get("variable") == MEASURE_PLACEHOLDER:
            if lead_variable is None:
                continue
            entry["variable"] = lead_variable
            Log.info(
                "[preset] own-column grouping %r rebased onto %s",
                entry.get("column"),
                lead_variable,
                layer=LAYER,
            )
    raw["factor_variables"] = [
        entry
        for entry in raw.get("factor_variables") or []
        if not (isinstance(entry, dict) and entry.get("variable") == MEASURE_PLACEHOLDER)
    ]


def _load_table(
    spec: PlotSpec, table_for: Callable[[PlotSpec], LongTable], label: str
) -> tuple[PlotSpec, LongTable | None, list[RestoreNote]]:
    """The target's table for *spec*. A load that fails because of a rebased
    own-column grouping (the new variable has no such column) is retried
    without those groupings, each dropped with a note."""
    plotted = _plotted(spec)

    def is_own(group) -> bool:
        return any(group.is_own_column(variable) for variable in plotted)

    try:
        return spec, table_for(spec), []
    except Exception as first:
        own = [(i, group) for i, group in enumerate(spec.factor_variables) if is_own(group)]
        Log.warn(
            "[preset] %s: loading %s's data failed (%s)%s",
            label,
            spec.display_name(),
            first,
            "; retrying without its own-column groupings" if own else "",
            layer=LAYER,
        )
        if own:
            kept = [g for g in spec.factor_variables if not is_own(g)]
            trimmed = replace(spec, factor_variables=kept)
            try:
                table = table_for(trimmed)
            except Exception as second:
                first = second
            else:
                notes = [
                    RestoreNote(
                        f"factor_variables[{i}]",
                        NoteKind.NOT_IN_DATA,
                        f"grouping by {group.column!r} dropped: it was a column "
                        f"of the preset's variable, and {group.variable} cannot "
                        f"be grouped by it ({first})",
                        group.column,
                    )
                    for i, group in own
                ]
                return trimmed, table, notes
        return spec, None, [
            RestoreNote(
                "",
                NoteKind.NOT_IN_DATA,
                f"{spec.display_name()}'s data could not be loaded, so the preset was "
                f"not checked against it: {first}",
            )
        ]


def _fit_kinds(
    spec: PlotSpec,
    table: LongTable,
    plot_types: "Sequence[CustomSignature] | None" = None,
) -> tuple[PlotSpec, list[RestoreNote]]:
    """Keep each layer's kind if the target can draw it, else fall back. The
    per-layer capability report (``capability.layer_summary``) is the one
    judge of which kinds a layer can draw, so the panel never shows a kind it
    then greys out. A plot type is judged by :func:`_fit_plot_type` among
    *plot_types*; without them it is kept unchecked."""
    from .capability import capabilities
    from .slots import is_axis_line

    notes: list[RestoreNote] = []
    for index in range(len(spec.layers)):
        layer = spec.layers[index]
        if is_axis_line(layer):
            continue
        if layer.kind is PlotKind.CUSTOM:
            if plot_types is not None:
                spec, more = _fit_plot_type(spec, index, table, plot_types)
                notes += more
            continue
        try:
            entries = capabilities(spec, table).get("layers") or []
        except Exception as exc:
            Log.warn(
                "[preset] %s: could not judge kind %s (%s); kept",
                layer.name, layer.kind, exc, layer=LAYER,
            )
            continue
        entry = next((e for e in entries if e.get("name") == layer.name), None)
        if entry is None:
            continue
        mine = next((k for k in entry.get("kinds", []) if k.get("kind") == str(layer.kind)), None)
        if mine is None or mine.get("available"):
            continue
        reason = mine.get("reason")
        fallback = _builtin_fallback(spec, index, table)
        path = f"layers[{index}].kind"
        if fallback is None:
            notes.append(
                RestoreNote(
                    path,
                    NoteKind.KIND_UNAVAILABLE,
                    f"{layer.name} cannot be drawn as {layer.kind}"
                    f"{f' ({reason})' if reason else ''}, and no other kind is available",
                    str(layer.kind),
                )
            )
            continue
        kind, slots = fallback
        note = RestoreNote(
            path,
            NoteKind.KIND_UNAVAILABLE,
            f"{layer.name} cannot be drawn as {layer.kind}"
            f"{f' ({reason})' if reason else ''}; drawn as {kind}",
            str(layer.kind),
        )
        Log.warn("[apply_preset] kind (%s): %s", note.kind, note.message, layer=LAYER)
        notes.append(note)
        spec = _with_layer(spec, index, kind=kind, slots=slots)
    return spec, notes


def shape_warning(made_on_shape: str | None, shape: str | None) -> str | None:
    """Why a preset may not fit a variable of *shape*, or None.

    The rail's warning on a preset made on a differently shaped variable. It
    still applies; :func:`apply_preset` reports what did not carry over.
    """
    if not made_on_shape or not shape or made_on_shape == shape:
        return None
    return (
        f"made on a {made_on_shape} variable; this one is {shape}, so some "
        f"settings may not carry over"
    )


def _log_apply(
    label: str,
    spec: PlotSpec,
    kinds_before: list,
    notes: list[RestoreNote],
    *,
    checked: bool,
) -> None:
    # Each note was logged where it arose (restore, reconcile, load, kind).
    kinds_after = [layer.kind for layer in spec.layers]
    Log.info(
        "[preset] applied %r to %s: %d note(s), kinds %s%s",
        label,
        spec.display_name(),
        len(notes),
        [str(k) for k in kinds_after]
        if kinds_before == kinds_after
        else f"{[str(k) for k in kinds_before]}->{[str(k) for k in kinds_after]}",
        "" if checked else " (not checked against data)",
        layer=LAYER,
    )
