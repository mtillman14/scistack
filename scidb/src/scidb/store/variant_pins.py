"""Variant pins: the DEFAULT variant of a variable.

``.claude/plan-variants-popup.md`` Stage 2; the rules are in
``docs/claude/variant-pins-and-deletion.md`` §2. In short:

* A pin says *which variant an unnamed load gets*. It hides nothing. A load
  that names a variant (``Variant(X, ...)``, Plot Studio variant rows) still
  reaches every other one, and ``AcrossVariants`` still pools them all. That
  is why a pin is NOT ``_record.excluded``: that flag removes records from
  every load, named or not.
* A pin stores a variant card's ``selection``: canonical coordinate keys
  (``fn.param``, ``__code__.fn``, ``__run__.fn``). A downstream record's
  coordinate holds its upstream keys, so a pin on an upstream variable narrows
  downstream defaults through the same filter, with no extra machinery
  (:func:`effective_default`).
* Pins on several variables of one chain merge per key, and the pin NEAREST to
  the loaded variable wins (user decision D5).
* Gaps are strict: where the pinned variant does not exist, the default load
  returns nothing (D3).

**One owner.** Every surface that resolves "the default" calls
:func:`default_load_args` (loaders) or :func:`default_records_by_schema` (the
node-state predictor). Both sit on :func:`effective_default`. Nothing else
re-derives it, so a run and the node state it is judged by cannot disagree
about what the default is.

Storage: ``_variant_pin``, one row per pin ever made. Moving or releasing a pin
releases the old one and never removes it, so the history of "what was the
default, when, and why" stays in the database. The table is append-only
(``.claude/plan-duckdb-owned-state.md`` D1, WP A5): ``_variant_pin__log``
gains the pin's row when it is made and again, with ``released_at`` and
``release_reason`` set, when it is released; the view ``_variant_pin`` shows
each pin's newest row.

**A stored pin names code by its FULL hash, a pin in memory by label.** A card
names a code version by its label (``__code__.fn: "3f9c2ab"``, the start of
the hash: :func:`~scidb.provenance.query.code_version_labels`), and a label is
only as long as it needs to be among the versions that have records now. The
row therefore stores ``"sha:<function_hash>"`` (:func:`_stored_form`, on
write), and every read turns it back into today's label (:func:`_live_form`).
Rows written when versions were numbered ``v1``/``v2`` already hold the hash,
so they read unchanged. Tests: ``tests/test_pin_code_version_stability.py``.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from sciduckdb import append_log

from scidb.model.log import Log
from scidb.store.tables import VARIANT_PIN

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

TABLE = VARIANT_PIN.name


@dataclass
class VariantPin:
    pin_id: str
    variable: str
    #: Canonical selection (``variant.normalize_selection``), values as stored.
    selection: dict
    reason: str
    pinned_at: str
    released_at: str | None = None
    release_reason: str | None = None

    @property
    def active(self) -> bool:
        return self.released_at is None


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------


#: Prefix of a code version stored by function hash (see the module docstring).
HASH_PREFIX = "sha:"


def _code_fn(key: str) -> str | None:
    """The function a ``__code__.<fn>`` key names, or None for any other key
    (including a bare ``__code__``, which names no function to look up)."""
    from scidb.model.variant import CODE_PIN_PREFIX

    if key.startswith(f"{CODE_PIN_PREFIX}."):
        return key[len(CODE_PIN_PREFIX) + 1 :]
    return None


def _versions_of(duck, selection: dict) -> dict:
    """``{fn: [{"version", "function_hash", ...}]}`` for the functions the
    selection's code keys name. No query when it names none (every load reads
    the pins, and most pins name no code version)."""
    fns = [fn for fn in map(_code_fn, selection) if fn]
    if not fns:
        return {}
    from scidb.provenance.query import function_versions

    return function_versions(duck, fns)


def _stored_form(duck, selection: dict) -> dict:
    """``selection`` as the row stores it: each ``__code__.<fn>: <label>`` becomes
    ``"sha:<hash>"``. ``"latest"``, a value already stored by hash, and a label
    no version carries are kept as they are."""
    versions = _versions_of(duck, selection)
    out = dict(selection)
    for key, value in selection.items():
        fn = _code_fn(key)
        if fn is None or not isinstance(value, str):
            continue
        for v in versions.get(fn, []):
            if v["version"] == value:
                out[key] = HASH_PREFIX + v["function_hash"]
                break
    return out


def _live_form(duck, selection: dict, *, pin_id: str = "") -> dict:
    """``selection`` as consumers see it: each ``"sha:<hash>"`` becomes the
    label that code version has NOW.

    * A function with one version left has no code axis (``code_version_ordinals``
      omits it, and so do the cards), so the key is dropped: every record of
      that function is that version.
    * A hash with no records left (its version was deleted) stays
      ``"sha:<hash>"``. It matches no record, which is the strict-gap rule;
      ``delete_variant`` releases such a pin itself.
    """
    versions = _versions_of(duck, selection)
    out = dict(selection)
    for key, value in selection.items():
        fn = _code_fn(key)
        if fn is None or not (isinstance(value, str) and value.startswith(HASH_PREFIX)):
            continue
        fn_hash = value[len(HASH_PREFIX) :]
        known = {v["function_hash"]: v["version"] for v in versions.get(fn, [])}
        if fn_hash not in known:
            Log.info(
                f"variant_pins: pin {pin_id} names {fn} code {fn_hash}, which has "
                f"no records now; it matches nothing"
            )
        elif len(known) < 2:
            del out[key]
            Log.debug(
                f"variant_pins: pin {pin_id}: {fn} code {fn_hash} is its only "
                f"version, so {key} is not an axis now; dropped"
            )
        else:
            out[key] = known[fn_hash]
            Log.debug(f"variant_pins: pin {pin_id}: {fn} code {fn_hash} is {known[fn_hash]} now")
    return out


def _row_to_pin(row, duck) -> VariantPin:
    pin_id, variable, selection_json, reason, at, released, rel_reason = row
    return VariantPin(
        pin_id=pin_id,
        variable=variable,
        selection=_live_form(duck, json.loads(selection_json), pin_id=pin_id),
        reason=reason,
        pinned_at=at,
        released_at=released,
        release_reason=rel_reason,
    )


_COLUMNS = (
    "pin_id, variable, selection_json, reason, pinned_at, "
    "released_at, release_reason"
)


def active_pins(db: "DatabaseManager") -> dict[str, VariantPin]:
    """``{variable: VariantPin}`` for every variable with an active pin.

    Read fresh every time: the table is tiny, and caching it would let one
    process miss a pin another wrote between its sessions.
    """
    duck = db._duck
    if not duck.table_exists(TABLE):
        return {}
    rows = duck.fetchall(
        f"SELECT {_COLUMNS} FROM {TABLE} WHERE released_at IS NULL "
        f"ORDER BY pinned_at"
    )
    out: dict[str, VariantPin] = {}
    for row in rows:
        pin = _row_to_pin(row, duck)
        if pin.variable in out:
            # pin_variant releases the old row before writing the new one, so
            # this is another writer's doing. Newest wins, and say so.
            Log.warn(
                f"variant_pins: {pin.variable} has more than one active pin; "
                f"using the newest ({pin.pin_id}, {pin.pinned_at})"
            )
        out[pin.variable] = pin
    return out


def pin_history(db: "DatabaseManager", variable: str | None = None) -> list[VariantPin]:
    """Every pin ever made (active and released), oldest first."""
    duck = db._duck
    if not duck.table_exists(TABLE):
        return []
    if variable is None:
        rows = duck.fetchall(f"SELECT {_COLUMNS} FROM {TABLE} ORDER BY pinned_at")
    else:
        rows = duck.fetchall(
            f"SELECT {_COLUMNS} FROM {TABLE} WHERE variable = ? ORDER BY pinned_at",
            [variable],
        )
    return [_row_to_pin(r, duck) for r in rows]


def _now() -> str:
    return datetime.now().isoformat()


def pin_variant(
    db: "DatabaseManager", variable, selection: dict, reason: str
) -> VariantPin:
    """Make ``selection`` the default variant of ``variable``.

    The selection must name exactly one variant card. If its records span two
    cards (a selection the pin vocabulary cannot make exact), the pin is
    refused, because it would quietly make two variants the default. An active
    pin on the same variable is released first, with a reason that names the
    new pin.
    """
    from scidb.inspect.variant_cards import build_variant_cards
    from scidb.provenance.query import records_for_variant
    from scidb.model.variant import normalize_selection

    name = getattr(variable, "__name__", variable)
    if not reason or not str(reason).strip():
        raise ValueError("pin_variant needs a reason; it is the audit trail")
    # Stored by hash; validated and returned as today's labels. A selection
    # that already holds "sha:" values (restore_deleted re-pinning a released
    # pin) goes through the same two steps.
    stored = _stored_form(db._duck, normalize_selection(selection or {}))
    canonical = _live_form(db._duck, stored)

    rids = set(records_for_variant(db, name, canonical))
    if not rids:
        raise ValueError(
            f"pin_variant({name}): the selection {canonical} matches no records"
        )
    cards = build_variant_cards(db, name, include_runs=False)
    hit = [c for c in cards.cards if rids & set(c.record_ids)]
    if len(hit) != 1:
        raise ValueError(
            f"pin_variant({name}): the selection {canonical} matches records of "
            f"{len(hit)} variant cards {[c.card_id for c in hit]}; pin exactly "
            f"one (use a card's own selection)"
        )

    previous = active_pins(db).get(name)
    if previous is not None:
        _release(db, previous, f"replaced by a new pin: {reason}")

    pin = VariantPin(
        pin_id=uuid.uuid4().hex[:16],
        variable=name,
        selection=canonical,
        reason=str(reason),
        pinned_at=_now(),
    )
    _append(db._duck, pin, json.dumps(stored, sort_keys=True, default=str))
    Log.info(
        f"variant_pins: pinned {name} -> card {hit[0].card_id} "
        f"selection={canonical} stored={stored} ({len(rids)} record(s) now the default"
        f"{'; replaced pin ' + previous.pin_id if previous else ''}) reason={reason!r}"
    )
    return pin


def pin_newest(db: "DatabaseManager", variable, reason: str) -> VariantPin:
    """Move ``variable``'s pin to its most recently saved variant card.

    The GUI's "Move pin to the new output" choice before a run (D6), applied
    once the run has finished. "Newest" is the card with the latest
    ``last_saved``. A tie between two cards is refused rather than guessed,
    since one run can write two variants at the same instant.
    """
    from scidb.inspect.variant_cards import build_variant_cards

    name = getattr(variable, "__name__", variable)
    cards = [c for c in build_variant_cards(db, name, include_runs=False).cards if c.last_saved]
    if not cards:
        raise ValueError(f"pin_newest({name}): no saved variants")
    newest = max(c.last_saved for c in cards)
    tied = [c for c in cards if c.last_saved == newest]
    if len(tied) > 1:
        raise ValueError(
            f"pin_newest({name}): {len(tied)} variants were saved last at the same "
            f"instant {[c.card_id for c in tied]}; pick one"
        )
    Log.info(f"variant_pins: pin_newest({name}) -> card {tied[0].card_id} ({newest})")
    return pin_variant(db, name, tied[0].selection, reason)


def release_pin(db: "DatabaseManager", variable, reason: str) -> VariantPin | None:
    """Release ``variable``'s active pin. Returns it, or None if there was none."""
    name = getattr(variable, "__name__", variable)
    if not reason or not str(reason).strip():
        raise ValueError("release_pin needs a reason; it is the audit trail")
    pin = active_pins(db).get(name)
    if pin is None:
        Log.info(f"variant_pins: release_pin({name}): no active pin")
        return None
    return _release(db, pin, str(reason))


def _append(duck, pin: VariantPin, selection_json: str) -> int:
    """Append *pin*'s row (as stored: *selection_json* is the stored form)."""
    return append_log.append(
        duck,
        VARIANT_PIN.log,
        [
            {
                "pin_id": pin.pin_id,
                "variable": pin.variable,
                "selection_json": selection_json,
                "reason": pin.reason,
                "pinned_at": pin.pinned_at,
                "released_at": pin.released_at,
                "release_reason": pin.release_reason,
            }
        ],
    )


def _release(db, pin: VariantPin, reason: str) -> VariantPin:
    """Release *pin*: append its stored row again with ``released_at`` and
    ``release_reason`` set. The stored selection is re-read, not rebuilt from
    *pin* (whose selection is in today's labels, not the stored hashes)."""
    duck = db._duck
    row = duck.fetchone(f"SELECT selection_json FROM {TABLE} WHERE pin_id = ?", [pin.pin_id])
    if row is None:
        raise ValueError(f"variant_pins: no stored pin {pin.pin_id} to release")
    pin.released_at = _now()
    pin.release_reason = reason
    _append(duck, pin, row[0])
    Log.info(f"variant_pins: released {pin.variable} pin {pin.pin_id} reason={reason!r}")
    return pin


# ---------------------------------------------------------------------------
# Which pins reach a variable: the variable-type ancestry
# ---------------------------------------------------------------------------

#: Attribute on the connection object holding ``(invocation_count, {out_type:
#: {in_type, ...}})``. The type graph only changes when an invocation is
#: written, so the invocation count is its fingerprint. Stored ON the
#: connection (not in a dict keyed by ``id()``) so it dies with it: a new
#: database can reuse a closed one's id, and with an equal invocation count it
#: would read the other database's graph.
_TYPE_GRAPH_ATTR = "_scidb_variant_pin_type_graph"


def forget_type_graph(duck) -> None:
    """Drop the cached type graph. Its fingerprint is the invocation COUNT,
    which a delete lowers and later saves can raise back to the cached value
    with a different graph; every real delete (``variant_delete``,
    ``clear_data``) calls this after committing."""
    if getattr(duck, _TYPE_GRAPH_ATTR, None) is not None:
        setattr(duck, _TYPE_GRAPH_ATTR, None)
        Log.debug("variant_pins: type graph cache dropped")


def _type_parents(duck) -> dict[str, set]:
    """``{variable type: {direct input variable types}}`` from the graph.

    A glued input reports its SOURCE type, matching how ``pipeline_structure``
    describes type flow. Two queries plus one glue lookup, cached on the
    invocation count.
    """
    from scidb.provenance import query as pq
    from scidb.provenance.graph import GLUE_TYPE, NON_VARIABLE_INPUT_TYPES

    (count,) = duck.fetchone("SELECT COUNT(*) FROM _invocation")
    cached = getattr(duck, _TYPE_GRAPH_ATTR, None)
    if cached is not None and cached[0] == count:
        Log.debug(f"variant_pins: type graph cache hit ({count} invocations)")
        return cached[1]
    t0 = time.perf_counter()
    rows = duck.fetchall(
        "SELECT DISTINCT ro.type, ri.type, "
        "CASE WHEN ri.type = ? THEN ii.input_record_id END "
        "FROM _invocation_input ii "
        "JOIN _record ri ON ri.record_id = ii.input_record_id "
        "JOIN _invocation_output io ON io.invocation_id = ii.invocation_id "
        "JOIN _record ro ON ro.record_id = io.output_record_id "
        f"WHERE ri.type NOT IN {pq._types_sql(NON_VARIABLE_INPUT_TYPES)}",
        [GLUE_TYPE, *NON_VARIABLE_INPUT_TYPES],
    )
    glue_rids = [g for _o, _i, g in rows if g is not None]
    glue_src = pq.glue_source_batch(duck, glue_rids) if glue_rids else {}
    parents: dict[str, set] = {}
    for out_type, in_type, glue_rid in rows:
        if glue_rid is not None:
            in_type = (glue_src.get(glue_rid) or {}).get("variable_type") or in_type
        if in_type == out_type or in_type == GLUE_TYPE:
            continue
        parents.setdefault(out_type, set()).add(in_type)
    try:
        setattr(duck, _TYPE_GRAPH_ATTR, (count, parents))
    except AttributeError:  # pragma: no cover - a slotted connection: no cache
        Log.debug("variant_pins: connection takes no attributes; type graph uncached")
    Log.debug(
        f"variant_pins: type graph rebuilt ({count} invocations, "
        f"{sum(len(v) for v in parents.values())} edge(s)) in "
        f"{(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return parents


def _ancestors_by_distance(duck, variable: str) -> dict[str, int]:
    """``{ancestor type: shortest distance}``, ``variable`` itself at 0."""
    parents = _type_parents(duck)
    dist = {variable: 0}
    frontier = [variable]
    while frontier:
        nxt = []
        for t in frontier:
            for p in parents.get(t, ()):
                if p not in dist:
                    dist[p] = dist[t] + 1
                    nxt.append(p)
        frontier = nxt
    return dist


# ---------------------------------------------------------------------------
# The default
# ---------------------------------------------------------------------------


def effective_default(
    db: "DatabaseManager", variable, *, upstream_only: bool = False
) -> tuple[dict, list[str]] | None:
    """``(selection, [pinned variables it came from])`` for an unnamed load of
    ``variable``, or None when no pin reaches it.

    The pins on ``variable`` and on every variable upstream of it merge per
    key, farthest first, so the nearest pin wins a key both set (D5).
    ``upstream_only`` leaves ``variable``'s own pin out: what the default would
    be without it, which is how a card detects a pin that disagrees upstream.
    """
    name = getattr(variable, "__name__", variable)
    pins = active_pins(db)
    if not pins:
        return None
    dist = _ancestors_by_distance(db._duck, name)
    reaching = sorted(
        (v for v in pins if v in dist and not (upstream_only and v == name)),
        key=lambda v: (-dist[v], v),
    )
    if not reaching:
        return None
    merged: dict = {}
    for v in reaching:
        for key, value in pins[v].selection.items():
            if key in merged and merged[key] != value:
                Log.info(
                    f"variant_pins: default for {name}: {v}'s pin overrides "
                    f"{key}={merged[key]!r} with {value!r} (nearer pin wins)"
                )
            merged[key] = value
    return merged, reaching


def has_defaults(db: "DatabaseManager") -> bool:
    """Whether any unnamed load could differ from "every current variant"."""
    from scidb.provenance.query import replaced_inputs

    return bool(active_pins(db) or replaced_inputs(db._duck))


def _default_filter(db, variable) -> "tuple[dict, str] | None":
    """``(filter, where it came from)`` for an unnamed load, or None: the pins
    that reach *variable*, and no record made with a replaced Parameter value
    (``provenance.query.replaced_inputs``). A value a pin names is kept."""
    from scidb.model.variant import CURRENT_VALUES, VALUES_PIN
    from scidb.provenance.query import replaced_inputs

    found = effective_default(db, variable)
    selection, why = ({}, []) if found is None else (dict(found[0]), [f"pin(s) on {found[1]}"])
    replaced = replaced_inputs(db._duck)
    if replaced:
        selection[VALUES_PIN] = CURRENT_VALUES
        why.append(f"not {sorted({w for keys in replaced.values() for w in keys.values()})}")
    return (selection, "; ".join(why)) if selection else None


def default_load_args(
    db, variable, branch_params_filter: dict | None, version_id: str
) -> tuple[dict | None, str]:
    """The ``(branch_params_filter, version_id)`` a load should use.

    Unchanged unless the load is UNNAMED (no filter) and ``latest``, and a pin
    reaches the variable or a Parameter's value was replaced. Then the default selection becomes the filter, and
    the version rule follows ``variant.pin_loads_uncollapsed`` exactly as for
    an explicit pin.
    """
    if branch_params_filter or version_id != "latest" or db is None:
        return branch_params_filter, version_id
    if not hasattr(db, "_duck"):
        return branch_params_filter, version_id
    found = _default_filter(db, variable)
    if found is None:
        return branch_params_filter, version_id
    from scidb.model.variant import pin_loads_uncollapsed

    selection, sources = found
    new_version = "all" if pin_loads_uncollapsed(selection) else "latest"
    Log.info(
        f"[default] {getattr(variable, '__name__', variable)}: no variant named; "
        f"loading the default {selection} ({sources}, "
        f"version_id={new_version})"
    )
    return selection, new_version


def default_records_by_schema(db, variable) -> dict | None:
    """``{schema_id: [record_id, ...]}`` of the default records, or None when no
    pin reaches ``variable``. The node-state predictor's view of the default,
    resolved through the loader's own ``records_for_variant``. Read once per
    variable in a canvas build (``provenance.query._shared_read``): do not
    change the returned dict."""
    from scidb.provenance.query import _shared_read

    name = getattr(variable, "__name__", variable)
    return _shared_read(
        db._duck, "default_records", name, lambda: _read_default_records(db, name)
    )


def _read_default_records(db, name: str) -> dict | None:
    """:func:`default_records_by_schema`, read from the database."""
    found = _default_filter(db, name)
    if found is None:
        return None
    from scidb.provenance.query import _chunked_in, records_for_variant

    selection, sources = found
    rids = records_for_variant(db, name, selection)
    out: dict = {}
    if rids:
        for rid, sid in _chunked_in(
            db._duck,
            "SELECT record_id, schema_id FROM _record WHERE record_id IN ({ph})",
            rids,
        ):
            out.setdefault(sid, []).append(rid)
    Log.info(
        f"[default] node-state prediction for {name}: {len(rids)} default "
        f"record(s) at {len(out)} location(s) ({sources})"
    )
    return out
