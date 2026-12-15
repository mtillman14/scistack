"""Which plot settings are the DATA DESIGN, the one owner (statistics S11).

A figure and a StatStudio table may hold different designs (user decision
2026-10-17). Both studios show a banner when they diverge, and each has a
one-way "Sync to…" button. What syncs is the design and only the design: the
variables, the roles, the grouping order, the collapse, filters and
exclusions, joined factors, derived keys and variant selection. Display settings
(kind, colours, sizes, text, layout) never sync. Neither do stats-only
settings, which do not live on a ``PlotSpec`` at all.

:data:`DESIGN_FIELDS` classifies every ``PlotSpec`` field once. It is read by:

- :func:`design_of` / :func:`design_fingerprint`: what a stats spec stores,
  and what the banners compare;
- :func:`design_diff`: the banner's list of differences, with labels;
- :func:`copy_design`: the Sync buttons, in both directions.

``tests/test_design.py`` fails on an unclassified field, the same guard
``presets.FIELD_CLASSES`` has. The two tables answer different questions
(what travels with a preset vs. what is the design), so they are separate,
but each has one owner.

The plot layer never imports statistics. A stats spec *holds* a ``PlotSpec``
as its design carrier, and the GUI service compares the two.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, fields, replace
from enum import Enum
from typing import Any

from scistacklog import Log

from .spec import Aggregation, Layer, PlotSpec, Role, layer_path

LAYER = "scistackplot"


class SyncClass(str, Enum):
    """Whether a setting is part of the data design."""

    #: Changes which rows exist or what a row means. Syncs.
    DESIGN = "design"
    #: How the rows are drawn. Never syncs.
    DISPLAY = "display"

    def __str__(self) -> str:
        return self.value


_D, _P = SyncClass.DESIGN, SyncClass.DISPLAY

#: Blocks classified per sub-field: ``aggregate.pooled`` changes the rows
#: (weight by N), while ``aggregate.statistic`` / ``.error`` only draw them.
_SPLIT_BLOCKS: dict[str, type] = {"aggregate": Aggregation}

#: The plot's own path for its layers: classified per LAYER field
#: (:data:`LAYER_FIELDS`), never as a whole.
LAYERS = "layers"

#: Every ``PlotSpec`` field but ``layers``, classified.
DESIGN_FIELDS: dict[str, SyncClass] = {
    # The plot's name is what it is called, not what it holds.
    "name": _P,
    # Which variables and variants are drawn: per layer (LAYER_FIELDS).
    LAYERS: _D,
    # The plot level and Individual/Summary write roles (roles.figure_level_roles),
    # so they change which rows a figure averages: design.
    "figure_level": _D,
    # The default "one mark per": what every layer without its own averages.
    "mark_level": _D,
    # Which key is above which decides what a level averages: design.
    "key_order": _D,
    "figure_by": _D,
    "roles": _D,
    "groups": _D,
    # Which key paints the marks. The key itself is in `groups`.
    "color": _P,
    # Whether the project's figure hooks finish this figure: display only.
    "hooks": _P,
    "show_missing_levels": _P,
    "facet": _P,
    "y_axis": _P,
    "style": _P,
    "aliases": _P,
    "colors": _P,
    "panel_overrides": _P,
    "difference_bars": _P,
    # Which results the figure draws: display. The facts are handed in per
    # resolve and never stored (`derived`).
    "stat_marks": _P,
    "derived": _P,
    # A datetime's wall clock depends on the zone it is read in, so a
    # converted time is a different value (scistackplot.reduce.temporal).
    "time_zone": _D,
    "filters": _D,
    "location_filter": _D,
    "factor_variables": _D,
    # Which of the project's derived keys the rows are keyed by.
    "uses": _D,
    # Written with the sets that average the key in every layer.
    "set_aside": _D,
    "derived_keys": _D,
    "key_matches": _D,
}

#: Every ``Layer`` field, classified. A layer's identity (its name) and what
#: it draws FROM (slots, the cell statistic, compare) are design; how it
#: draws (kind, colour, weights, options) is display.
LAYER_FIELDS: dict[str, SyncClass] = {
    "name": _D,
    "slots": _D,
    # The stats layer reads rows at a fixed analysis kind, so a bar-vs-box
    # choice never moves a number.
    "kind": _P,
    "custom": _P,
    "panel": _P,
    # Shown or hidden (the Layers list's checkbox): what is on the figure, not
    # what any number is.
    "visible": _P,
    "axis": _P,
    "span": _P,
    "colour": _P,
    # What paints an axis line's lines, level by level: no number moves.
    "colour_by": _P,
    "line_weight": _P,
    "sample_weight": _P,
    "marker_size": _P,
    "alpha": _P,
    # A 1-D slot's cell statistic makes the scalar each row holds.
    "cell_statistic": _D,
    "index_column": _D,
    "aggregate.statistic": _P,
    "aggregate.error": _P,
    "aggregate.pooled": _D,
    "show_sample": _P,
    "join_sample": _P,
    "sample_color": _P,
    "sample_in_legend": _P,
    # Compare-to-reference changes the values themselves.
    "comparison": _D,
    # Individual/Summary writes roles (roles.figure_level_roles): it changes
    # which rows a figure averages. The shade only draws them.
    "summary": _D,
    # What a summary averages over: it moves the numbers.
    "level": _D,
    # Which records share a mark: what every number on the figure is.
    "group_by": _D,
    # A layer's own row filter (a named where= kept to one outcome): which
    # rows are analysed, like the figure's filters.
    "where": _D,
    "shade": _P,
    # How a histogram bins, a KDE smooths and a regression fits: drawing,
    # like the kind. Count vs proportion changes the numbers each mark is.
    "histogram": _P,
    "kde": _P,
    "regression": _P,
    "categorical": _D,
    "bar": _P,
}

#: What the banner calls each design field.
LABELS: dict[str, str] = {
    LAYERS: "Layers (variables, variants, cell statistic, compare)",
    "roles": "Roles",
    "figure_level": "One figure per",
    "mark_level": "One mark per",
    "key_order": "Key order",
    "figure_by": "Separate figures",
    "groups": "Grouping order",
    "time_zone": "Time zone",
    "filters": "Filters",
    "location_filter": "Schema locations",
    "factor_variables": "Joined factors",
    "uses": "Derived keys in use",
    "set_aside": "Keys not used",
    "derived_keys": "Derived keys",
    "key_matches": "Key comparisons",
}

#: What the banner calls each layer design field (``layers[<name>].<field>``).
LAYER_LABELS: dict[str, str] = {
    "name": "Layer",
    "slots": "Variables and variants",
    "cell_statistic": "Cell statistic",
    "summary": "Summary",
    "index_column": "Index column",
    "aggregate.pooled": "Pooled",
    "comparison": "Compare to reference",
    "categorical": "Count or proportion",
}


def _expected_paths(cls: type, skip: tuple[str, ...] = ()) -> set[str]:
    expected: set[str] = set()
    for f in fields(cls):
        if not f.init or f.name in skip:
            continue
        if f.name in _SPLIT_BLOCKS:
            expected.update(f"{f.name}.{sub.name}" for sub in fields(_SPLIT_BLOCKS[f.name]))
        else:
            expected.add(f.name)
    return expected


def unclassified_fields() -> tuple[list[str], list[str]]:
    """``(missing, stale)``: PlotSpec and Layer fields with no class, and
    entries naming no field (Layer paths are written ``layers[].<field>``).
    Drives ``test_every_plot_field_is_classified``."""
    expected = _expected_paths(PlotSpec) | {
        f"{LAYERS}[].{path}" for path in _expected_paths(Layer)
    }
    known = set(DESIGN_FIELDS) | {f"{LAYERS}[].{path}" for path in LAYER_FIELDS}
    return sorted(expected - known), sorted(known - expected)


def design_paths() -> list[str]:
    return [path for path, cls in DESIGN_FIELDS.items() if cls is SyncClass.DESIGN]


def layer_design_paths() -> list[str]:
    return [path for path, cls in LAYER_FIELDS.items() if cls is SyncClass.DESIGN]


def _get(obj: Any, path: str) -> Any:
    head, _, tail = path.partition(".")
    value = getattr(obj, head)
    return getattr(value, tail) if tail else value


def _value_at(spec: PlotSpec, path: str) -> Any:
    if path == LAYERS:
        # Each layer's design, in layer order: which layers exist, what they
        # draw from, and how its rows are formed.
        return [
            {lp: _jsonable(_get(layer, lp)) for lp in layer_design_paths()}
            for layer in spec.layers
        ]
    return _get(spec, path)


def _jsonable(value: Any) -> Any:
    """A design value as plain JSON, through the spec's own serialisers."""
    if isinstance(value, Enum):
        return str(value)
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if hasattr(value, "__dataclass_fields__"):
        return _jsonable(asdict(value))
    return value


def design_of(spec: PlotSpec) -> dict[str, Any]:
    """The design fields of ``spec`` as JSON, keyed by path."""
    return {path: _jsonable(_value_at(spec, path)) for path in design_paths()}


def design_fingerprint(spec: PlotSpec) -> str:
    """A short stable digest of :func:`design_of`, for "has it diverged?"."""
    text = json.dumps(design_of(spec), sort_keys=True, default=str)
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class DesignDifference:
    """One design field that differs between two specs."""

    path: str
    label: str
    a: str
    b: str

    def to_dict(self) -> dict[str, str]:
        return {"path": self.path, "label": self.label, "a": self.a, "b": self.b}


def _summary(path: str, value: Any) -> str:
    """Short human text for a design value (the banner's two sides)."""
    if path == "roles" and isinstance(value, dict):
        return ", ".join(f"{k}={v}" for k, v in sorted(value.items())) or "(none)"
    if path == "groups" and isinstance(value, list):
        # Innermost first in the spec; read outermost-first, as nested ticks do.
        return " × ".join(reversed([str(v) for v in value])) or "(none)"
    if isinstance(value, list) and all(isinstance(v, str) for v in value):
        return ", ".join(value) or "(none)"
    if value in (None, [], {}):
        return "(none)"
    if isinstance(value, bool):
        return "on" if value else "off"
    if isinstance(value, (str, int, float)):
        return str(value)
    text = json.dumps(value, sort_keys=True, default=str)
    return text if len(text) <= 80 else text[:77] + "…"


def design_diff(a: PlotSpec, b: PlotSpec) -> list[DesignDifference]:
    """Every design field where ``a`` and ``b`` differ, in table order.

    Roles compare as a mapping, so the order the roles were assigned in is not
    a difference. Everything else compares by its JSON form.
    """
    da, db = design_of(a), design_of(b)
    out = []
    for path in design_paths():
        va, vb = da[path], db[path]
        same = (
            dict(va or {}) == dict(vb or {})
            if path == "roles"
            else json.dumps(va, sort_keys=True, default=str) == json.dumps(vb, sort_keys=True, default=str)
        )
        if same:
            continue
        if path == LAYERS:
            out.extend(_layer_differences(va, vb))
            continue
        out.append(DesignDifference(path, LABELS.get(path, path), _summary(path, va), _summary(path, vb)))
    Log.debug(
        "design diff: %d field(s) differ%s",
        len(out),
        f" ({', '.join(d.path for d in out)})" if out else "",
        layer=LAYER,
    )
    return out


def _layer_differences(va: list[dict], vb: list[dict]) -> list[DesignDifference]:
    """The layers' design differences: field by field when both plots have
    the same layers (by name, in order), else the layer list as a whole."""
    names_a, names_b = [d.get("name") for d in va], [d.get("name") for d in vb]
    if names_a != names_b:
        return [DesignDifference(LAYERS, LABELS[LAYERS], _summary(LAYERS, names_a), _summary(LAYERS, names_b))]
    out = []
    for da, db in zip(va, vb):
        for lp in layer_design_paths():
            x, y = da.get(lp), db.get(lp)
            if json.dumps(x, sort_keys=True, default=str) != json.dumps(y, sort_keys=True, default=str):
                label = LAYER_LABELS.get(lp, lp)
                out.append(DesignDifference(
                    layer_path(da["name"], lp),
                    label if len(va) == 1 else f"{da['name']}: {label}",
                    _summary(lp, x),
                    _summary(lp, y),
                ))
    return out


@dataclass(frozen=True)
class SyncNote:
    """A display setting that pointed at a factor the new design dropped."""

    path: str
    message: str

    def to_dict(self) -> dict[str, str]:
        return {"path": self.path, "message": self.message}


def _copy_layers(source: list[Layer], target: list[Layer]) -> list[Layer]:
    """The source's layers, in its order, each keeping the TARGET's display
    settings when the target has a layer of the same name (a layer's name is
    its identity). A layer only the target has is gone: which layers exist is
    design."""
    by_name = {layer.name: layer for layer in target}
    out = []
    for layer in source:
        own = by_name.get(layer.name)
        if own is None:
            out.append(layer)
            continue
        merged = own
        for path in layer_design_paths():
            head, _, tail = path.partition(".")
            if tail:
                block = replace(getattr(merged, head), **{tail: getattr(getattr(layer, head), tail)})
                merged = replace(merged, **{head: block})
            else:
                merged = replace(merged, **{head: getattr(layer, head)})
        out.append(merged)
    return out


def copy_design(source: PlotSpec, target: PlotSpec) -> tuple[PlotSpec, list[SyncNote]]:
    """``target`` with every design field taken from ``source`` (one way,
    wholesale — no merging). Display settings stay ``target``'s.

    A display setting that names a factor no longer in the right role is
    cleared, with a note: the colour must be a grouping layer, and
    "show sample" and its colour must name collapsed keys.
    """
    changes: dict[str, Any] = {}
    for path in design_paths():
        if path == LAYERS:
            changes[LAYERS] = _copy_layers(source.layers, target.layers)
            continue
        head, _, tail = path.partition(".")
        if tail:
            block = changes.get(head, getattr(target, head))
            changes[head] = replace(block, **{tail: getattr(getattr(source, head), tail)})
        else:
            changes[head] = getattr(source, head)
    result = replace(target, **changes)
    notes: list[SyncNote] = []
    grouped = {name for name, role in result.roles.items() if role is Role.GROUP}
    collapsed = {name for name, role in result.roles.items() if role is Role.COLLAPSE}
    if result.color and result.color not in grouped:
        notes.append(SyncNote("color", f"colour by {result.color!r} cleared: it is no longer a grouping layer"))
        result = replace(result, color=None)
    layers = []
    for layer in result.layers:
        kept = [name for name in layer.show_sample if name in collapsed]
        if kept != list(layer.show_sample):
            dropped = [n for n in layer.show_sample if n not in collapsed]
            notes.append(SyncNote(
                "show_sample", f"{layer.name}: show sample for {dropped!r} cleared: no longer collapsed"
            ))
            layer = replace(layer, show_sample=kept)
        if layer.sample_color and layer.sample_color not in result.roles:
            notes.append(SyncNote("sample_color", f"{layer.name}: sample colour {layer.sample_color!r} cleared"))
            layer = replace(layer, sample_color=None)
        layers.append(layer)
    result = replace(result, layers=layers)
    Log.info(
        "design sync: %d design field(s) copied, %d display note(s)%s",
        len(design_paths()),
        len(notes),
        "".join(f"; {n.message}" for n in notes),
        layer=LAYER,
    )
    return result, notes
