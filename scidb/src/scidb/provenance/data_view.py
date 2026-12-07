"""The data view: what data do I have? (GitHub #28)

One row per location, one narrow column per variable in pipeline order.
This module is what the GUI reads; it computes nothing of its own:

* each column is ``scidb.provenance.status.location_status`` (the one owner
  of per-location state), keyed by :func:`location_key`;
* the rows are :func:`_row_locations` (the one owner of which locations the
  view lists): every saved location when showing every variable, else only
  the locations the shown columns have cells at;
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

import time
from typing import TYPE_CHECKING

from scidb.model.log import Log
from scidb.provenance import status as st

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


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
) -> dict:
    """Every column of the data view, its footer and the rows' locations.

    *variables*: names or classes (default: every variable, pipeline order).
    *variants*: ``{variable: selection}``, a column's chosen variant (a
    variant card's ``selection``; ``{}`` = every variant pooled).

    Focused on ONE variable, the reply's ``variant`` holds its variant
    choices and the one shown (:func:`_variant_choice`): the one asked for,
    else the current variant when there is exactly one (user decision
    2026-12-02), else every variant pooled.
    """
    from scidb.provenance.query import variable_type_edges, variable_types_in_pipeline_order

    t0 = time.perf_counter()
    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    order = variable_types_in_pipeline_order(duck, variable_type_edges(duck))
    if variables is not None:
        wanted = [getattr(v, "__name__", v) for v in variables]
        order = [v for v in order if v in wanted] + [v for v in wanted if v not in order]
    variants = dict(variants or {})
    variant = None
    if variables is not None and len(order) == 1:
        variant = _variant_choice(db, order[0], variants)
        variants[order[0]] = variant["selected"] or {}
    columns = []
    timings: dict[str, float] = {}
    for name in order:
        t1 = time.perf_counter()
        try:
            vs = st.location_status(db, name, variant=(variants or {}).get(name), fn_registry=fn_registry)
        except Exception as e:  # one column must never hide the others
            Log.warn(f"[data_view] {name}: {type(e).__name__}: {e}")
            columns.append({"variable": name, "error": f"{type(e).__name__}: {e}"})
            continue
        timings[name] = time.perf_counter() - t1
        columns.append({**_column(vs, schema_keys), "data_kind": _data_kind(db, name)})
    focused = variables is not None
    locations = _row_locations(db, schema_keys, columns if focused else None, columns)
    Log.info(
        f"[data_view] {len(columns)} column(s), {len(locations)} row location(s) "
        f"({'focused on ' + str(order) if focused else 'every variable'})"
    )
    orders, location_orders = _location_orders(db, locations, schema_keys)
    Log.timings("data_view", timings, extra=f"{len(columns)} column(s)", total=time.perf_counter() - t0)
    return {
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
        "variant": variant,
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
    cells = {}
    for loc in vs.locations:
        # Each record at the location it is saved at; the run location's
        # state (present, outdated, ...) is every one of its records' state.
        groups: dict[str, list[str]] = {}
        for rid in loc.record_ids:
            groups.setdefault(location_key(vs.record_locations.get(rid, loc.location), keys), []).append(rid)
        for key, rids in (groups or {location_key(loc.location, keys): []}).items():
            cells[key] = {
                "state": loc.state,
                "glyph": loc.glyph,
                "detail": loc.detail,
                "record_ids": rids[:5],
            }
    # The footer counts the cells the view lists, so it agrees with the rows:
    # one per saved trial of a distributed output (10 trials -> 10/10, not
    # the run's 1/1), one per planned location otherwise (the same count:
    # planned locations have distinct keys). A not-run location is one cell.
    counts = {s: 0 for s in st.STATES}
    for cell in cells.values():
        counts[cell["state"]] += 1
    expected = len(cells) - counts[st.EXCLUDED]
    present = counts[st.PRESENT] + counts[st.WARNING] + counts[st.OUTDATED]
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


def _row_locations(
    db, schema_keys: list[str], columns: list[dict] | None, columns_all: list[dict] | None = None
) -> list[str]:
    """The locations the view lists as rows (location keys, schema order).

    *columns* None (every variable): every location where anything is saved.
    Otherwise only the locations the shown columns have cells at (present,
    expected or excluded), so a focused view lists that variable's rows only.
    """
    if columns is None:
        out: dict[str, None] = {}
        for combo in db.distinct_schema_combinations(schema_keys) if schema_keys else []:
            loc = {k: str(v) for k, v in zip(schema_keys, combo) if v is not None}
            out[location_key(loc, schema_keys)] = None
        # Locations the full-depth combinations cannot list: a not-recorded
        # key (``—``) or a ragged "all" row. Only rows at every schema key, so
        # a coarser column's cells never become rows of their own; and only a
        # column that runs at those keys: one re-keyed to where it saves
        # (``status.saved_keys``) has saved locations the combinations list already,
        # and a not-run location spelled ``(all)`` that is not a row.
        for col in columns_all or ():
            if list(col.get("keys") or []) != list(schema_keys):
                continue
            if list(col.get("run_keys") or []) != list(schema_keys):
                continue
            for key in col.get("cells", {}):
                if key:
                    out[key] = None
        return list(out)
    seen: dict[str, None] = {}
    for col in columns:
        for key in col.get("cells", {}):
            if key:
                seen[key] = None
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
