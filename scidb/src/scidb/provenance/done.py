"""Which of a run's combinations are already done, in one query.

A combination is done when its invocation -- the id the save path would stamp
on its output, computed by THE recipe (``provenance.save.invocation_identity``)
from the run's config keys and the combination's edges -- already has an
output of every output type at the combination's location, with data, not
excluded. The invocation id is content-addressed: function hash, every input
record, constants, run options, level, selection. So "the same id has an
output here" means "this exact computation was done here".

Plan: ``.claude/plan-rerun-skip-and-ragged-pathinput-combos.md``, step 2. In
SHADOW mode for now: ``foreach_prepare._apply_pre_combo_hook`` computes this
beside the per-combo skip hook (``foreach._build_skip_hook``), which still
decides, and logs every combination where the two disagree (``[skip-shadow]``).
Once real runs show no disagreement, this becomes the skip decision and node
state reads it too, so the Run button and the node colour share one answer.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Iterable, Mapping

from scidb.model.log import Log
from scidb.store.deleted_records import has_data_sql
from scidb.store.record_exclusion import not_excluded_sql
from scidb.store.schema_values import schema_str
from scidb.store.unrecorded import is_unrecorded

if TYPE_CHECKING:
    from scidb.run.bindings import RunBindings


def _combo_identity(config_keys: Mapping[str, Any], bindings: "RunBindings", combo: Mapping, cache: dict):
    """``(invocation_id, meta, edges)`` for *combo*: the run's config keys plus
    the combination's selection (the identity half of the metadata
    ``foreach_save._row_save_metadata`` builds), its typed edges, and the id
    ``invocation_identity`` (the one recipe) gives them."""
    from scidb.provenance.save import invocation_identity

    selection = bindings.selection_of(combo)
    axis = selection.axis if selection is not None else None
    edges = bindings.for_combo(combo)
    key = (tuple(sorted(tuple(e) for e in edges)), axis.to_json() if axis is not None else None)
    hit = cache.get(key)
    if hit is None:
        meta = dict(config_keys)
        if axis is not None:
            meta["__selection"] = axis.to_json()
        hit = (invocation_identity(meta, edges), meta, edges)
        cache[key] = hit
    return hit


def combo_invocation_id(config_keys: Mapping[str, Any], bindings: "RunBindings", combo: Mapping, cache: dict) -> str:
    """The ``invocation_id`` the save path would stamp for *combo*."""
    return _combo_identity(config_keys, bindings, combo, cache)[0]


def _location(combo: Mapping, keys: list[str]) -> tuple:
    return tuple(None if is_unrecorded(combo.get(k)) else schema_str(combo.get(k)) for k in keys)


def _present_outputs(db, config_keys, bindings, combos: list, cache: dict):
    """``(location keys, invocation ids, present)``: one query over
    ``_invocation_output`` for every distinct invocation id of *combos*;
    *present* maps ``(invocation_id, type, location)`` to the output record
    ids there (with data, not excluded)."""
    schema_keys = list(db.dataset_schema_keys)
    keys = [k for k in schema_keys if any(k in c for c in combos)]
    inv_ids = [combo_invocation_id(config_keys, bindings, c, cache) for c in combos]

    from scidb.provenance.query import _chunked_in

    cols = "".join(f', s."{k}"' for k in keys)
    rows = _chunked_in(
        db._duck,
        "SELECT io.invocation_id, r.type, r.record_id" + cols + " FROM _invocation_output io "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "LEFT JOIN _schema s ON r.schema_id = s.schema_id "
        "WHERE io.invocation_id IN ({ph}) "
        f"AND {has_data_sql('r')} AND {not_excluded_sql('r')}",
        list(dict.fromkeys(inv_ids)),
    )
    present: dict = {}
    for row in rows:
        loc = tuple(None if v is None else schema_str(v) for v in row[3:])
        rids = present.setdefault((row[0], row[1], loc), [])
        if row[2] not in rids:
            rids.append(row[2])
    return keys, inv_ids, present


def done_combos(
    db,
    config_keys: Mapping[str, Any],
    bindings: "RunBindings",
    combos: Iterable[Mapping],
    output_types: list[str],
) -> tuple[list[bool], list[str]]:
    """``(done, invocation_ids)``, one entry per combination in *combos*.

    Done: an output of each type in *output_types* at the combination's
    location (its schema keys; an output saved finer, by ``distribute``,
    still carries them) under the combination's invocation id.
    """
    combos = list(combos)
    if not combos or not output_types:
        return [False] * len(combos), [""] * len(combos)
    keys, inv_ids, present = _present_outputs(db, config_keys, bindings, combos, {})
    done = [
        all((inv, t, _location(c, keys)) in present for t in output_types)
        for inv, c in zip(inv_ids, combos)
    ]
    return done, inv_ids


def skipped_graph_records(
    db,
    config_keys: Mapping[str, Any],
    bindings: "RunBindings",
    combos: list,
    outputs: list,
    pooled_params=(),
) -> list:
    """The graph records a skipped run hands ``provenance.save.record_run``:
    each skipped combination's EXISTING output records, with the metadata and
    edges that name their invocation.

    ``record_run`` writes the graph with ``ON CONFLICT DO NOTHING`` (an output
    keeps its slot) and appends this run's rows: the run, its step name, the
    declared Parameter names, the PathInput specs it used. So a skipped
    combination records those like a reproduced one, and no data row is
    written (plan-skip-refreshes-run-details.md). A combination with no
    complete output set here (the hook skipped what this query would not) is
    left out and logged.
    """
    from scidb.provenance.save import GraphRecord

    combos = list(combos)
    if not combos or not outputs:
        return []
    names = [getattr(o, "__name__", str(o)) for o in outputs]
    cache: dict = {}
    keys, _inv_ids, present = _present_outputs(db, config_keys, bindings, combos, cache)
    records: list = []
    missing = 0
    for combo in combos:
        inv, meta, edges = _combo_identity(config_keys, bindings, combo, cache)
        loc = _location(combo, keys)
        found = [present.get((inv, t, loc)) for t in names]
        if not all(found):
            missing += 1
            continue
        for num, (out, rids) in enumerate(zip(outputs, found)):
            for rid in rids:
                records.append(GraphRecord(
                    names[num],
                    getattr(out, "schema_version", 1),
                    num,
                    rid,
                    meta,
                    bindings=edges,
                    invocation_id=inv,
                    pooled_params=pooled_params,
                ))
    if missing:
        Log.warn(
            f"[skip-refresh] {missing}/{len(combos)} skipped combination(s) have no "
            f"complete output set under their invocation; their run details are "
            f"not refreshed (see the [skip-shadow] lines)"
        )
    return records


def output_order_change(duck, fn_name: str, output_types: list[str]) -> "str | None":
    """Why this call's ``outputs=`` order differs from the order the latest
    run with the same output types recorded, or ``None``.

    Order is not identity (``_run_outputs`` records it beside the run), so a
    skip check alone would keep the old order while the function now returns
    its values in the new one. A changed order therefore recomputes. Only
    runs with the SAME set of types compare: a function called with other
    outputs elsewhere is another step, not a reorder.
    """
    from scidb.provenance.query import recorded_output_orders

    current = [str(t) for t in output_types]
    if len(current) < 2:
        return None
    for order in recorded_output_orders(duck, [fn_name]).get(fn_name, []):
        if sorted(order) == sorted(current):
            if order != current:
                return f"outputs order changed ({', '.join(order)} -> {', '.join(current)})"
            return None
    return None


def compare_with_hook(
    db,
    fn_name: str,
    config_keys: Mapping[str, Any],
    bindings: "RunBindings",
    combos: list,
    output_types: list[str],
    hook_skips: list[bool],
    hook_seconds: float,
) -> int:
    """Shadow mode: log where :func:`done_combos` disagrees with the skip
    hook's decisions (*hook_skips*, one per combination). Returns the number of
    disagreements. Never raises: a failure here must not stop a run."""
    started = time.perf_counter()
    try:
        done, inv_ids = done_combos(db, config_keys, bindings, combos, output_types)
    except Exception as exc:  # diagnostics only
        Log.warn(f"[skip-shadow] {fn_name}: set query failed: {type(exc).__name__}: {exc}")
        return -1
    seconds = time.perf_counter() - started
    diffs = [i for i, (h, d) in enumerate(zip(hook_skips, done)) if h != d]
    Log.info(
        f"[skip-shadow] {fn_name}: hook skips {sum(hook_skips)}/{len(combos)} in "
        f"{hook_seconds * 1000:.1f} ms, set query skips {sum(done)}/{len(combos)} in "
        f"{seconds * 1000:.1f} ms, {len(diffs)} disagreement(s)"
    )
    schema_keys = set(db.dataset_schema_keys)
    for i in diffs[:20]:
        loc = {k: v for k, v in combos[i].items() if k in schema_keys}
        Log.warn(
            f"[skip-shadow] {fn_name} {loc}: hook={'skip' if hook_skips[i] else 'compute'} "
            f"set={'skip' if done[i] else 'compute'} invocation={inv_ids[i]}"
        )
    return len(diffs)
