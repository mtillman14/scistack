"""The data view: what data do I have? (GitHub #28)

One row per location, one narrow column per variable in pipeline order.
This module is what the GUI reads; it computes nothing of its own:

* each column is ``scidb.provenance.status.location_status`` (the one owner
  of per-location state), keyed by :func:`location_key`;
* the rows are :func:`_row_locations` (the one owner of which locations the
  view lists): the locations the shown columns have cells at, in every view,
  so the full view lists every column's planned locations at any depth;
* a column's cells are at the keys its records are saved at
  (``status.saved_keys``): the step's level, or deeper for a step that saves
  below it (``distribute``, whose saved locations status plans: ∅ missing
  where other data has a trial it lacks); the footer counts those cells;
* each column's footer is ``present/expected``: expected is the step's
  planned locations (``status.planned_locations``) minus excluded ones;
* each row location shows in its key order (``scidb.store.key_orders``, the
  one owner: a planning group's scoped order, else the default). ``orders``
  is the distinct orders, ``location_orders`` each location's index in it.

It replaces Inventory, Coverage, View Schema Locations and Expected
locations in the GUI (those stay in scidb and the CLI: hidden, not deleted).
The "where did my subjects go?" drop-off was removed 2026-12-02: the state
filters and the footers answer it.
"""

from __future__ import annotations

import dataclasses
import time
from typing import TYPE_CHECKING

from scidb.model.log import Log
from scidb.provenance import status as st

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

#: Rows the focused table sends; past it, the reply says ``truncated`` and the
#: GUI's sort and search cover these rows only (plan D1: load once, sort in
#: the browser).
TABLE_ROW_LIMIT = 5000


def location_key(location: dict, keys: list[str]) -> str:
    """THE text key of a location at *keys*: ``subject=01|trial=3``. The GUI
    builds the same string for a row's projection onto a column's keys.

    A key the location holds as ``None`` is not recorded and is spelled
    ``—`` (``scidb.store.unrecorded``); a key of *keys* the location leaves
    out is a ragged key's "all" row, spelled ``(all)``
    (``inventory.ALL_LEVELS``, the word the inventory already uses). Both
    are words the backend owns; the GUI shows them as they are.
    """
    from scidb.provenance.inventory import ALL_LEVELS
    from scidb.store.unrecorded import UNRECORDED_TEXT

    parts = []
    for k in keys:
        if k not in location:
            parts.append(f"{k}={ALL_LEVELS}")
        elif location[k] is None:
            parts.append(f"{k}={UNRECORDED_TEXT}")
        else:
            parts.append(f"{k}={location[k]}")
    return "|".join(parts)


def parse_location_key(key: str) -> dict:
    """``{key: value text}`` from a :func:`location_key` (the GUI's
    ``parseKey``). The ``(all)`` / ``—`` words come back as text."""
    out = {}
    for part in key.split("|"):
        k, sep, v = part.partition("=")
        if sep and k:
            out[k] = v
    return out


def data_view(
    db: "DatabaseManager",
    variables=None,
    *,
    fn_registry: dict | None = None,
    variants: dict | None = None,
    where: list[dict] | None = None,
    resolve_class=None,
) -> dict:
    """Every column of the data view, its footer and the rows' locations.

    *variables*: names or classes (default: every variable, pipeline order).
    *variants*: ``{variable: selection}``, a column's chosen variant (a
    variant card's ``selection``; ``{}`` = every variant pooled).

    Focused on ONE variable, the reply's ``variant`` holds its variant
    choices and the one shown (:func:`_variant_choice`): the one asked for,
    else the current variant when there is exactly one (user decision
    2026-12-02), else every variant pooled.

    Focused on ONE variable, the reply's ``table`` is its values with each
    row's state (:func:`focused_table`); *where* (filter dicts) and
    *resolve_class* (name -> variable class) filter its rows.

    Inside a key scope (``scidb.within_key_scope``: a tab stated
    ``task = 6MWT``) only the scope's locations are listed, by the rule a
    step's verdict uses; the reply's ``within`` holds it.
    """
    from scidb.model.figure_identity import is_figure_type
    from scidb.provenance.mixed import cleanup_of, mixed_saves
    from scidb.provenance.query import variable_type_edges, variable_types_in_pipeline_order

    t0 = time.perf_counter()
    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    order = variable_types_in_pipeline_order(duck, variable_type_edges(duck))
    if variables is not None:
        wanted = [getattr(v, "__name__", v) for v in variables]
        figures = [v for v in wanted if is_figure_type(v)]
        if figures:
            Log.info(f"[data_view] refused: {figures} are figures, not data tables")
            raise ValueError(
                f"{', '.join(figures)} is a figure, not a data table: open it in Plot Studio"
            )
        order = [v for v in order if v in wanted] + [v for v in wanted if v not in order]
    else:
        order = [v for v in order if not is_figure_type(v)]
    variants = dict(variants or {})
    variant = None
    if variables is not None and len(order) == 1:
        variant = _variant_choice(db, order[0], variants)
        variants[order[0]] = variant["selected"] or {}
    columns = []
    table = None
    location_filter = _scope_filter()
    timings: dict[str, float] = {}
    for name in order:
        t1 = time.perf_counter()
        try:
            vs = st.location_status(
                db, name, variant=(variants or {}).get(name), fn_registry=fn_registry,
                location_filter=location_filter,
            )
        except Exception as e:  # one column must never hide the others
            Log.warn(f"[data_view] {name}: {type(e).__name__}: {e}")
            columns.append({"variable": name, "error": f"{type(e).__name__}: {e}"})
            continue
        timings[name] = time.perf_counter() - t1
        columns.append({**_column(vs, schema_keys), "data_kind": _data_kind(db, name)})
        if variables is not None:
            # Results of more than one save at one place (scidb.provenance.mixed).
            columns[-1]["mixed"] = cleanup_of(mixed_saves(db, name))
        if variant is not None:
            table = focused_table(db, vs, where=where, resolve_class=resolve_class)
    focused = variables is not None
    reply = _reply(db, columns)
    within = f" within {reply['within_text']}" if reply["within"] else ""
    Log.info(
        f"[data_view] {len(columns)} column(s), {len(reply['locations'])} row location(s) "
        f"({'focused on ' + str(order) if focused else 'every variable'}){within}"
    )
    Log.timings("data_view", timings, extra=f"{len(columns)} column(s)", total=time.perf_counter() - t0)
    return {**reply, "variant": variant, "table": table}


def _scope_filter(locations=None):
    """The ambient key scope (narrowed by a ``locations=`` selection) as the
    ``LocationFilter`` a step's verdict uses; None when nothing narrows."""
    from scidb.store import key_scope
    from scifor.locations import LocationFilter

    flt = LocationFilter.of(key_scope.with_scope(locations))
    return None if flt.is_empty() else flt


def step_view(
    db: "DatabaseManager", verdict: "st.StepVerdict", *, fn_registry: dict | None = None, locations=None
) -> dict:
    """One step, its inputs and outputs side by side at each location.

    *verdict* is the step's own (``status.step_status``), so the output
    columns ARE the states it was judged by: a table of them cannot disagree
    with the canvas node. An input's column answers "where is there data?"
    (``status.location_status``), narrowed by the same key scope and
    *locations* selection. The reply is :func:`data_view`'s shape, each
    column with its ``role``, plus ``verdict``. An output column's ``mixed``
    is the clean-up of the very places the step's ``⚠ mixed`` chip counts.
    """
    from scidb.provenance.mixed import cleanup_of

    t0 = time.perf_counter()
    schema_keys = list(db.dataset_schema_keys)
    location_filter = _scope_filter(locations)
    outputs = [vs for vs in verdict.outputs if vs.variable]
    written = {vs.variable for vs in outputs}
    timings: dict[str, float] = {}
    columns = []
    for name in dict.fromkeys(x for x in verdict.inputs if x not in written):
        t1 = time.perf_counter()
        try:
            vs = st.location_status(db, name, fn_registry=fn_registry, location_filter=location_filter)
            columns.append({**_column(vs, schema_keys), "role": "input"})
        except Exception as e:  # one column must never hide the others
            Log.warn(f"[step_view] {name}: {type(e).__name__}: {e}")
            columns.append({"variable": name, "role": "input", "error": f"{type(e).__name__}: {e}"})
        timings[name] = time.perf_counter() - t1
    n_inputs = len(columns)
    columns += [
        {
            **_column(vs, schema_keys),
            "role": "output",
            "mixed": cleanup_of([m for m in verdict.mixed if m.variable == vs.variable]),
        }
        for vs in outputs
    ]
    reply = _reply(db, columns)
    figures = _figures(db, verdict, outputs, columns[n_inputs:])
    Log.info(
        f"[step_view] {verdict.function_name}: {verdict.status_line()}; {n_inputs} input column(s), "
        f"{len(outputs)} output column(s), {len(reply['locations'])} row location(s)"
    )
    Log.timings(f"step_view({verdict.function_name})", timings, total=time.perf_counter() - t0)
    return {**reply, "figures": figures, "verdict": {**verdict.to_dict(location_limit=0), "outputs": []}}


def steps_view(
    db: "DatabaseManager", name: str, members, *, outputs=None, fn_registry: dict | None = None
) -> dict:
    """Several steps read as one (a GUI submodule): what goes in, what comes
    out and what is made inside, side by side at each location.

    *members*: ``step_group.Member`` in pipeline order, each with its own
    ``status.step_status`` verdict. *outputs*: the variables that leave the
    group (``step_group.group_status``). The reply is :func:`data_view`'s
    shape. Each column has its ``role`` (input / output / inside); a bad cell
    of a variable made inside shows the worst state behind it and, in
    ``cause``, the step it starts at. ``group`` holds the counts and the steps
    to look at.
    """
    from scidb.model.figure_identity import is_figure_type
    from scidb.provenance.step_group import group_status

    t0 = time.perf_counter()
    members = list(members)
    schema_keys = list(db.dataset_schema_keys)
    timings: dict[str, float] = {}
    group = group_status(name, members, outputs)
    timings["starts_at"] = time.perf_counter() - t0
    location_filter = _scope_filter()
    columns = []
    for x in dict.fromkeys(x for m in members for x in m.verdict.inputs if x not in group.variables):
        t1 = time.perf_counter()
        try:
            vs = st.location_status(db, x, fn_registry=fn_registry, location_filter=location_filter)
            columns.append({**_column(vs, schema_keys), "role": "input"})
        except Exception as e:  # one column must never hide the others
            Log.warn(f"[steps_view] {x}: {type(e).__name__}: {e}")
            columns.append({"variable": x, "role": "input", "error": f"{type(e).__name__}: {e}"})
        timings[x] = time.perf_counter() - t1
    inside = [v for v in group.variables if v not in group.outputs]
    for v in [*group.outputs, *inside]:
        vs = group.variables[v]
        column = {**_column(vs, schema_keys), "role": "output" if v in group.outputs else "inside"}
        if is_figure_type(v):  # SciStack's own type, never a variable the user made
            column["label"] = f"Figure of {vs.function_name}"
        for key, (loc, _rids) in _record_cells(vs, column["keys"]).items():
            if cause := group.cause_of(loc):
                column["cells"][key]["cause"] = cause.to_dict()
        columns.append(column)
    reply = _reply(db, columns)
    Log.info(
        f"[steps_view] {name}: {len(members)} step(s), {len(group.outputs)} output column(s), "
        f"{len(inside)} inside, {len(reply['locations'])} row(s); {group.verdict.coverage_text()}"
    )
    Log.timings(f"steps_view({name})", timings, total=time.perf_counter() - t0)
    return {**reply, "group": group.to_dict()}


def _figures(db, verdict, outputs: list, columns: list[dict]) -> "dict | None":
    """What only a ``plot_`` step has: ``{"per": keys one figure is drawn per,
    "shared": a warning or ""}``; each cell with a figure gets its ``file``
    (``figure_files``). None for any other step. The figure's column is called
    "Figure": its type is SciStack's own, never a variable the user made."""
    from scidb.model.roles import function_role
    from scidb.provenance.figure_files import figure_files

    if function_role(verdict.function_name) != "plot" or not outputs:
        return None
    shared = []
    for vs, column in zip(outputs, columns, strict=True):
        column["label"] = "Figure"
        here = {r for loc in vs.locations for r in loc.record_ids}
        found = figure_files(db, vs.variable, {r: at for r, at in vs.record_locations.items() if r in here})
        shared.append(found["shared"])
        for cell in column["cells"].values():
            file = next((found["files"][r] for r in cell["record_ids"] if r in found["files"]), None)
            if file is not None:
                cell["file"] = file.to_dict()
                if file.text:
                    cell["detail"] = " · ".join(x for x in (cell["detail"], file.text) if x)
    return {"per": list(verdict.level or []), "shared": next((s for s in shared if s), "")}


def _reply(db, columns: list[dict]) -> dict:
    """What every view of *columns* carries: the rows, their key orders, the
    legend and the key scope it was read in."""
    from scidb.store import key_scope

    schema_keys = list(db.dataset_schema_keys)
    locations = _row_locations(columns, schema_keys)
    orders, location_orders = _location_orders(db, locations, schema_keys)
    within = key_scope.current()
    return {
        "within": within,
        "within_text": key_scope.describe(within) if within else "",
        "schema_keys": schema_keys,
        "glyphs": dict(st.GLYPHS),
        "labels": dict(st.LABELS),
        # The legend: every state in THE order, with its one-line meaning.
        "states": list(st.STATES),
        "meanings": dict(st.MEANINGS),
        "locations": locations,
        "orders": orders,
        "location_orders": location_orders,
        "columns": columns,
    }


def _location_orders(db, locations: list[str], schema_keys: list[str]) -> "tuple[list[list[str]], list[int]]":
    """``(orders, index per location)``: the distinct key orders the rows show
    in, the default first, and which one each location uses."""
    from scidb.store.key_orders import key_orders_for

    try:
        per = key_orders_for([parse_location_key(k) for k in locations], db)
    except Exception as exc:  # display only: never fail the view over an order
        Log.warn(f"[data_view] key orders unavailable, default used: {exc!r}")
        per = [schema_keys] * len(locations)
    orders: list[list[str]] = [list(schema_keys)]
    index: list[int] = []
    for order in per:
        if order not in orders:
            orders.append(order)
        index.append(orders.index(order))
    if len(orders) > 1:
        Log.info(f"[data_view] rows show in {len(orders)} key order(s): {orders[1:]} besides the default")
    return orders, index


def _column(vs: "st.VariableStatus", schema_keys: list[str]) -> dict:
    # Where the records are saved: ``status.saved_keys`` (THE owner), so a
    # distributed step's trials are cells, ∅ missing where other data has a
    # trial it lacks (planned there by status, not here).
    keys = list(vs.saved_keys or vs.keys)
    notes = list(vs.notes)
    if keys != list(vs.keys):
        notes.append(
            f"{vs.variable} is saved per {', '.join(k for k in keys if k not in vs.keys)} below the "
            f"{', '.join(vs.keys) or 'dataset'} level {vs.function_name or 'it'} runs at: one row per saved "
            f"location"
        )
        Log.debug(f"[data_view] {vs.variable}: cells at saved keys {keys} (runs at {list(vs.keys)})")
    cells = {
        key: {"state": loc.state, "glyph": loc.glyph, "detail": loc.detail, "record_ids": rids[:5]}
        for key, (loc, rids) in _record_cells(vs, keys).items()
    }
    # The footer counts the cells the view lists, so it agrees with the rows:
    # one per saved trial of a distributed output (10 trials -> 10/10, not
    # the run's 1/1), one per planned location otherwise (the same count:
    # planned locations have distinct keys). A not-run location is one cell.
    counts = {s: 0 for s in st.STATES}
    for cell in cells.values():
        counts[cell["state"]] += 1
    expected = len(cells) - counts[st.EXCLUDED]
    present = counts[st.PRESENT] + counts[st.OUTDATED]
    return {
        "variable": vs.variable,
        "function_name": vs.function_name,
        "keys": keys,
        # The step's level (where it runs); `keys` is where it is saved.
        "run_keys": list(vs.keys),
        "resolved": vs.resolved,
        "cells": cells,
        "counts": counts,
        "footer": f"{present}/{expected}" if vs.resolved else "—",
        "present": present,
        # Cells minus excluded ones: the footer's "expected".
        "counted": expected,
        "unchecked": vs.unchecked,
        "notes": notes,
    }


def _record_cells(vs: "st.VariableStatus", keys: list[str]) -> dict:
    """THE rule for which cell each record is in: ``{cell key: (location
    status, every record id there)}`` at *keys* (``status.saved_keys``).

    Each record sits at the location it is saved at; the run location's state
    (present, outdated, ...) is every one of its records' state. A location
    with no record is one cell with no ids. The column's cells and the
    focused table's rows both read this, so they cannot disagree."""
    cells: dict[str, tuple] = {}
    for loc in vs.locations:
        groups: dict[str, list[str]] = {}
        for rid in loc.record_ids:
            groups.setdefault(location_key(vs.record_locations.get(rid, loc.location), keys), []).append(rid)
        for key, rids in (groups or {location_key(loc.location, keys): []}).items():
            cells[key] = (loc, rids)
    return cells


def _where_keep(db, name: str, keys: list[str], where: list[dict], resolve_class) -> "tuple[set[str], list[dict]]":
    """The cell keys every where= row passes at, and each row's counts.

    ``scidb.model.filters.filter_report`` owns pass / fail / no value; this
    only turns its locations into cell keys. Raises ValueError for a
    half-filled row or an unknown variable (``filter_parts``): a filter
    that silently became "no filter" would show rows the user left out."""
    from scidb.inspect.preview import _variable_class
    from scidb.model.filters import VERDICT_PASS, VERDICT_PREFIX, filter_report

    target = (resolve_class(name) if resolve_class else None) or _variable_class(name)
    frame, labels = filter_report(db, target, where, resolve_class or (lambda _n: None))
    verdicts = [f"{VERDICT_PREFIX}{n}" for n in range(len(labels))]
    keep: set[str] = set()
    for row in frame.to_dict("records"):
        if all(row[v] == VERDICT_PASS for v in verdicts):
            keep.add(location_key({k: row[k] for k in keys if row.get(k) is not None}, keys))
    counts = [
        {"text": label, **{v: int((frame[col] == v).sum()) for v in ("pass", "fail", "no value")}}
        for label, col in zip(labels, verdicts)
    ]
    return keep, counts


def focused_table(
    db: "DatabaseManager",
    vs: "st.VariableStatus",
    *,
    where: list[dict] | None = None,
    resolve_class=None,
    limit: int = TABLE_ROW_LIMIT,
) -> dict:
    """One variable's values as a flat table, each row with its cell's state.

    One row per data row of the shown variant (a table-valued variable gives
    several per location), plus one row with no values for each cell with no
    record (missing, not run, failed, excluded). Values come from
    ``scidb.inspect.preview`` (the load and the cell text); the join is by
    record id through :func:`_record_cells`, so rows of other variants are
    dropped (counted in the log). *where* rows (filter dicts) keep the rows
    whose location passes every filter, before the *limit*.
    """
    from scidb.inspect.preview import _json_cell, column_previews, load_frame

    t0 = time.perf_counter()
    timings: dict[str, float] = {}
    keys = list(vs.saved_keys or vs.keys)
    cells = _record_cells(vs, keys)
    cell_of = {rid: key for key, (_loc, rids) in cells.items() for rid in rids}

    t1 = time.perf_counter()
    frame, data_columns = load_frame(db, vs.variable)
    timings["load"] = time.perf_counter() - t1
    dropped = 0
    if "__record_id" in frame.columns:
        in_view = frame["__record_id"].isin(list(cell_of))
        dropped = int((~in_view).sum())
        frame = frame[in_view]
    else:
        frame = frame.iloc[0:0]

    where_counts = None
    where_error = None
    keep = None
    rows_where = [w for w in (where or []) if w]
    if rows_where:
        t1 = time.perf_counter()
        try:
            keep, where_counts = _where_keep(db, vs.variable, keys, rows_where, resolve_class)
        except ValueError as e:
            # Shown under the filters; no rows rather than every row, so a bad
            # filter never reads as "these rows passed".
            where_error = str(e)
            keep = set()
            Log.warn(f"[data_view] table {vs.variable}: where= refused: {e}")
        timings["where"] = time.perf_counter() - t1

    t1 = time.perf_counter()
    values_by_cell: dict[str, list[dict]] = {}
    if len(frame):
        for rid, values in zip(frame["__record_id"].tolist(), frame[data_columns].to_dict("records")):
            values_by_cell.setdefault(cell_of[rid], []).append(values)
    rows: list[dict] = []
    n_rows = 0
    filtered_out = 0
    for key, (loc, _rids) in cells.items():
        if keep is not None and key not in keep:
            filtered_out += 1
            continue
        found = values_by_cell.get(key) or [None]
        n_rows += len(found)
        for values in found:
            if len(rows) >= limit:
                break
            rows.append({
                "location_key": key,
                "state": loc.state,
                "glyph": loc.glyph,
                "detail": loc.detail,
                "values": {c: _json_cell(v) for c, v in values.items()} if values else {},
            })
    timings["join"] = time.perf_counter() - t1
    previews = column_previews(db, vs.variable, frame, data_columns)
    without = sum(1 for key in cells if key not in values_by_cell)
    Log.info(
        f"[data_view] table {vs.variable}: {len(frame)} data row(s) in {len(cells)} cell(s) "
        f"(+{without} cell(s) without data), {dropped} dropped (other variants, or outside the key scope), "
        f"{n_rows} row(s), {len(rows)} sent, truncated={n_rows > len(rows)}"
    )
    if where_counts is not None:
        Log.info(
            f"[data_view] table where: {len(where_counts)} filter(s) → "
            f"{len(cells) - filtered_out} of {len(cells)} location(s) kept"
        )
    Log.timings(f"data_view.table({vs.variable})", timings, total=time.perf_counter() - t0)
    return {
        "variable": vs.variable,
        "keys": keys,
        "columns": [dataclasses.asdict(p) for p in previews],
        "rows": rows,
        "n_rows": n_rows,
        "truncated": n_rows > len(rows),
        "where": where_counts,
        "where_error": where_error,
    }


def _data_kind(db, name: str) -> dict:
    """What the variable's data is ("dict of vectors"): the codec's words
    (``sciduckdb.describe_data_kind``) over the stored metadata and column
    types. Never fails the column: an unreadable type is "unknown"."""
    from sciduckdb import describe_data_kind

    try:
        store = db.record_store
        kind = describe_data_kind(store.dtype_meta(name), store.stored_column_types(name))
    except Exception as e:
        Log.warn(f"[data_view] {name}: data kind unavailable: {type(e).__name__}: {e}")
        return {"summary": "unknown", "columns": []}
    Log.debug(f"[data_view] {name}: data kind {kind['summary']}")
    return kind


def _selection_key(selection) -> str:
    """A selection's text, for log lines (``variant_signature``'s recipe)."""
    from scidb.run.bindings import variant_signature

    return variant_signature(selection)


def _same_selection(a, b) -> bool:
    """Whether two selections name the same variant once both have crossed
    the wire. A card's selection asked back by the GUI has been through JSON
    in the browser, which writes the float ``2.0`` as ``2``: the signatures'
    TEXT differs (``{"k": 2.0}`` vs ``{"k": 2}``) though the variant is the
    same. Comparing the decoded values (``2 == 2.0``) matches it. Regression:
    the Data popup's variant picker snapped back to "All variants (pooled)"."""
    import json

    return json.loads(_selection_key(a)) == json.loads(_selection_key(b))


def _variant_choice(db, name: str, asked: dict) -> dict:
    """One variable's variants for the data view's picker, and the one shown.

    ``choices``: every variant card, oldest V first ({card_id, ordinal,
    selection, label, is_default, records}); ``selected``: the selection
    shown (None = every variant pooled); ``run``: the newest recorded run
    that wrote the shown variant ({run_id, function_name}) for "Run report".
    The cards are ``variant_cards.build_variant_cards``' light build, the
    numbering and "current" the Variants popup and the canvas show.
    """
    from scidb.inspect.variant_cards import build_variant_cards, card_label

    t0 = time.perf_counter()
    try:
        cards = build_variant_cards(db, name, include_runs=False, detail=False).cards
    except Exception as e:  # raw / no records: no picker
        Log.debug(f"[data_view] {name}: no variant cards ({type(e).__name__}: {e})")
        cards = []
    choices = []
    for c in sorted(cards, key=lambda c: c.ordinal):
        choices.append({
            "card_id": c.card_id,
            "ordinal": c.ordinal,
            "selection": c.selection,
            "label": card_label(c),
            "is_default": c.is_default,
            "records": c.record_count,
            "_rids": c.record_ids,
        })
    if name in asked:
        selected = asked[name] or None
        why = "asked"
    else:
        defaults = [c for c in choices if c["is_default"]]
        selected = defaults[0]["selection"] if len(defaults) == 1 else None
        why = "current" if selected is not None else "pooled"
    card = next((c for c in choices if selected is not None and _same_selection(c["selection"], selected)), None)
    if card is not None:
        # The card's own selection (Python values: 2.0, not the wire's 2), so
        # the column's records are filtered exactly as the card counts them.
        selected = card["selection"]
    elif selected is not None:
        Log.warn(
            f"[data_view] {name}: asked selection {_selection_key(selected)} names no variant card; "
            f"cards: {[_selection_key(c['selection']) for c in choices]}"
        )
    run = _newest_run(db, card["_rids"] if card else [r for c in choices for r in c["_rids"]])
    for c in choices:
        c.pop("_rids")
    Log.info(
        f"[data_view] {name}: {len(choices)} variant(s); showing "
        f"{('V' + str(card['ordinal'])) if card else ('selection ' + _selection_key(selected) if selected else 'all pooled')} "
        f"({why}); newest run {run['run_id'] if run else None} in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return {
        "variable": name,
        "choices": choices,
        "selected": selected,
        "selected_card_id": card["card_id"] if card else None,
        "run": run,
    }


def _newest_run(db, record_ids: list[str]) -> dict | None:
    """The newest recorded run (one with a ``_run_summary`` row, so its
    report opens) whose invocations wrote any of *record_ids*."""
    from scidb.provenance import query as pq
    from scidb.provenance.run_summary import TABLE

    duck = db._duck
    if not record_ids or not duck.table_exists(TABLE) or not duck.table_exists("_run_invocation"):
        return None
    rows = pq._chunked_in(
        duck,
        "SELECT DISTINCT ri.run_id FROM _invocation_output io "
        "JOIN _run_invocation ri ON ri.invocation_id = io.invocation_id "
        "WHERE io.output_record_id IN ({ph})",
        sorted(set(record_ids)),
    )
    run_ids = sorted({r[0] for r in rows})
    if not run_ids:
        return None
    found = pq._chunked_in(
        duck,
        f"SELECT run_id, function_name, started_at FROM {TABLE} WHERE run_id IN ({{ph}})",
        run_ids,
    )
    if not found:
        return None
    run_id, fn, _at = max(found, key=lambda r: (r[2] is not None, r[2]))
    return {"run_id": run_id, "function_name": fn}


def _row_locations(columns: list[dict], schema_keys: list[str]) -> list[str]:
    """THE rows of every view: the locations the shown columns have cells
    at (present, expected or excluded; ``—`` and ``(all)`` included).

    The full view shows every column, so it lists every planned location of
    every variable, at whatever depth: a planning group whose data is saved
    per session, a subject nothing was saved for yet. A focused view lists
    its own columns' rows only. One rule, so "Expand all" shows the same
    statuses either way (bug 2026-12-08: the full view listed only
    ``_schema`` rows non-NULL at every key, so session-level data and
    unsaved coarse locations had no row).
    """
    seen: dict[str, None] = {}
    for col in columns:
        for key in col.get("cells", {}):
            if key:
                seen[key] = None
    n_keys = len(schema_keys)
    coarser = sum(1 for key in seen if key.count("|") + 1 < n_keys)
    Log.debug(
        f"[data_view] rows: {len(seen)} location(s) from {len(columns)} column(s); "
        f"{coarser} coarser than {schema_keys}"
    )
    return list(seen)


def cell_detail(db: "DatabaseManager", variable: str, record_ids: list[str]) -> dict:
    """What made the record(s) in one data-view cell: "made by f v3 with
    low_hz=20 from RawEMG@subject=S03/trial=T2", when, and its findings.
    Queries only (the value preview is ``inspect.preview``'s)."""
    from scidb.provenance import findings as fnd
    from scidb.provenance import query as pq

    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    rids = [r for r in record_ids if r][:5]
    produced = pq.producing_invocation_batch(duck, rids)
    inv_ids = sorted({v[0] for v in produced.values()})
    edges = pq.invocation_edges_batch(duck, inv_ids) if inv_ids else {}
    fns = {v[1] for v in produced.values()}
    ordinals = pq.code_version_ordinals(duck, fns) if fns else {}
    saved = pq.saved_at_batch(duck, rids)
    found = fnd.findings_for_records(db, rids)
    in_rids = sorted({v["record_id"] for e in edges.values() for v in e.get("var_inputs", [])})
    in_sids = dict(pq._chunked_in(
        duck, "SELECT record_id, schema_id FROM _record WHERE record_id IN ({ph})", in_rids
    )) if in_rids else {}
    in_locs = pq._schema_locations(duck, set(in_sids.values()), schema_keys)
    out = []
    for rid in rids:
        inv = produced.get(rid)
        if inv is None:
            out.append({"record_id": rid, "made_by": f"{variable} was saved by hand or loaded raw",
                        "saved_at": saved.get(rid), "findings": found.get(rid, []), "checked": False})
            continue
        inv_id, fn_name, fn_hash = inv
        e = edges.get(inv_id) or {}
        version = (ordinals.get(fn_name) or {}).get(fn_hash) or ""
        consts = ", ".join(f"{k}={v!r}" for k, v in sorted((e.get("constants") or {}).items()))
        froms = []
        for v in e.get("var_inputs", []):
            loc = in_locs.get(in_sids.get(v["record_id"]), {})
            where = "/".join(f"{k}={val}" for k, val in loc.items() if val is not None)
            froms.append(f"{v['variable_type']}@{where}" if where else v["variable_type"])
        text = f"made by {fn_name}" + (f" {version}" if version else "")
        if consts:
            text += f" with {consts}"
        if froms:
            text += " from " + ", ".join(froms[:6]) + (" …" if len(froms) > 6 else "")
        out.append({
            "record_id": rid,
            "function_name": fn_name,
            "version": version or None,
            "constants": {k: repr(v) for k, v in (e.get("constants") or {}).items()},
            "inputs": froms,
            "made_by": text,
            "saved_at": saved.get(rid),
            "findings": found.get(rid, []),
            "checked": True,
        })
    Log.debug(f"[data_view] cell_detail({variable}, {len(rids)} record(s))")
    return {"variable": variable, "records": out}
