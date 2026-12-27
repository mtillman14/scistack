"""Read side of the bipartite provenance graph.

Pure SQL traversal over ``_invocation`` / ``_invocation_input`` /
``_invocation_output`` (plus ``_record`` / ``_constant``), replacing the old
``version_keys`` / ``branch_params`` JSON-parsing heuristics with
provably-correct, indexable edge walks. See ``docs/claude/lineage-simplification.md``
§6 (derived branch_params), §8 (pipeline reconstruction), §9b (execution audit).

``DatabaseManager`` methods delegate here; the functions take a ``DatabaseManager``
(for ``_duck`` and ``dataset_schema_keys``) or a raw ``SciDuck``.
"""

from __future__ import annotations

import ast
import json
import logging
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

from scidb.model.display import DISPLAY_SELECTOR, is_display_selector
from scidb.run.bindings import signature_conflicts_with, variant_signature
from scidb.run.selection_axis import SELECTION_PARAM as _SELECTION_PARAM, SelectionAxis
from scidb.store.schema_values import from_schema_str
from scidb.store.record_exclusion import not_excluded_sql
from scidb.provenance.graph import (
    CONSTANT_TYPE,
    CONSTANT_GLUE_TYPE,
    EDGE_CONSTANT,
    EDGE_CONSTANT_GLUE,
    EDGE_SELECTION,
    EDGE_VARIABLE,
    GLUE_INPUT_PARAM,
    GLUE_RECORD_TYPES,
    GLUE_TYPE,
    INTERNAL_RECORD_TYPES,
    MERGE_TYPE,
    NON_VARIABLE_INPUT_TYPES,
    PATHINPUT_GLUE_TYPE,
    PATHINPUT_TYPE,
    SAVE_FUNCTION_NAME,
    SELECTION_TYPE,
    compute_selection_record_id,
    constants_identity_key,
    level_term,
    parse_glue_extra_param,
)
from scifor.distribute import distribute_option
from sciduckdb.read_memo import remember_reads

logger = logging.getLogger(__name__)

# One distribute value per _invocation row (the stated target, else the flag):
# every reader here selects ``distribute`` FROM ``scidb_invocation()``, the table
# macro built from graph.distribute_sql, the one reader of the column pair.
# Read back through distribute_option.


def _selection_label(axis_json: str) -> str:
    return SelectionAxis.from_json(axis_json).label


# How a glue chain's node names are joined into ``_invocation.function_name``
# (``glue_a > glue_b``). One separator, defined once, so the writer in
# provenance_save and the reader below cannot drift.
GLUE_NAME_SEPARATOR = " > "


def _types_sql(types) -> str:
    """``(?, ?, ...)`` for an ``IN`` over one of ``provenance``'s type sets
    (pass the set itself as the parameters), so no query spells the members."""
    return "(" + ", ".join("?" for _ in types) + ")"


def _safe_literal(value_repr):
    """Recover a typed constant value from its ``repr`` (``_constant.value_repr``).

    ``value_repr`` is ``repr(value)``, so ``ast.literal_eval`` round-trips
    int/float/str/bool/None/tuple/list/dict-of-literals back to the original
    value. Non-literal reprs (e.g. numpy) fall back to the raw string.
    """
    if value_repr is None:
        return None
    try:
        return ast.literal_eval(value_repr)
    except (ValueError, SyntaxError):
        return value_repr


# ---------------------------------------------------------------------------
# Primitive lookups
# ---------------------------------------------------------------------------
def producing_invocation(duck, record_id: str):
    """The invocation that produced ``record_id`` → ``(inv_id, fn_name, fn_hash)``
    or ``None`` for raw/manual records (no producing invocation)."""
    rows = duck.fetchall(
        "SELECT io.invocation_id, inv.function_name, inv.function_hash "
        "FROM _invocation_output io "
        "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
        "WHERE io.output_record_id = ? "
        "ORDER BY io.invocation_id LIMIT 1",
        [record_id],
    )
    return rows[0] if rows else None


def output_num_for(duck, record_id: str):
    """The ``output_num`` slot this record occupies on its producing invocation,
    or ``None`` if it has no producing invocation. Distinguishes the multiple
    records a single flatten/distribute call emits."""
    rows = duck.fetchall(
        "SELECT output_num FROM _invocation_output WHERE output_record_id = ? LIMIT 1",
        [record_id],
    )
    return rows[0][0] if rows else None


# ---------------------------------------------------------------------------
# Batched lookups — same results as the per-record primitives above, but built
# with O(depth) bulk queries instead of O(records × depth) round-trips. Used by
# the hot load paths (_find_record collapse, _assemble_df_from_records_and_data)
# where the per-record form was the dominant cost on large result sets.
# ---------------------------------------------------------------------------
def _chunked_in(duck, sql_template: str, ids, tail_params=None, chunk: int = 900):
    """Run ``sql_template`` (containing a single ``{ph}`` placeholder-list slot)
    over ``ids`` in chunks, returning the concatenated rows.

    ``tail_params`` are appended after the id placeholders on every chunk (for
    queries with trailing constant params, e.g. type filters).
    """
    tail_params = list(tail_params or [])
    out: list = []
    ids = list(ids)
    for start in range(0, len(ids), chunk):
        chunk_ids = ids[start : start + chunk]
        placeholders = ", ".join(["?"] * len(chunk_ids))
        sql = sql_template.format(ph=placeholders)
        out.extend(duck.fetchall(sql, chunk_ids + tail_params))
    return out


def producing_invocations_batch(duck, record_ids) -> dict:
    """**Every** invocation that produced each record →
    ``{record_id: [(inv_id, fn_name, fn_hash), ...]}``, ascending by ``inv_id``.

    Records with no producing invocation (raw/manual saves) are absent.

    Today's save path writes at most one producer per record: ``record_id``
    hashes the content **and** the save metadata (``__fn_hash``, the input
    rids, the run options), so a re-run after a code edit or under a different
    ``distribute``/``as_table`` lands on a *new* record rather than on this one
    (measured 2026-09-16). Re-running the *same* recipe reuses both the record
    and the invocation and appends a ``_run`` row — that reproduction is read
    off :func:`runs_for_invocations_batch`, not here.

    The schema still permits several producers (``_invocation_output`` has no
    uniqueness on ``output_record_id``), and a writer outside this save path —
    the MATLAB bridge, an import, a future identity change — could create
    them. This is the read that would report them; the singular
    :func:`producing_invocation` / :func:`producing_invocation_batch` keep
    picking one (the lowest id) because variant *identity* has to be a single
    value.
    """
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT io.output_record_id, io.invocation_id, inv.function_name, inv.function_hash "
        "FROM _invocation_output io "
        "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
        "WHERE io.output_record_id IN ({ph})",
        ids,
    )
    out: dict = {}
    for out_rid, inv_id, fn_name, fn_hash in rows:
        out.setdefault(out_rid, []).append((inv_id, fn_name, fn_hash))
    for producers in out.values():
        producers.sort(key=lambda p: p[0])
    multi = sum(1 for producers in out.values() if len(producers) > 1)
    if multi:
        logger.info(
            "producing_invocations_batch: %d/%d record(s) have more than one "
            "producing invocation (a second writer claimed the record; the "
            "for_each save path never does this)",
            multi,
            len(out),
        )
    return out


def producing_invocation_batch(duck, record_ids) -> dict:
    """Batched :func:`producing_invocation`.

    ``{record_id: (inv_id, fn_name, fn_hash)}`` for records that have a producing
    invocation (raw/manual records are absent from the map). Matches the
    per-record function's "lowest invocation_id wins" tie-break.

    **Deliberately lossy**: should a record ever carry a second producing
    invocation (see :func:`producing_invocations_batch` for when that can and
    cannot happen), the later one is dropped here. That is right for the
    callers of this function — variant identity, the ``_find_record`` latest
    collapse, the ``function_hash`` a trace node reports — each of which needs
    ONE value and must keep reporting the one it always has. A caller that
    wants every producer reads the plural function instead.
    """
    return {
        rid: producers[0]
        for rid, producers in producing_invocations_batch(duck, record_ids).items()
    }


def runs_for_invocations_batch(duck, invocation_ids) -> dict:
    """``{invocation_id: [(run_id, timestamp, where_clause), ...]}``,
    oldest run first — the ``_run_invocation`` ⨝ ``_run`` join, batched.

    One (chunked) query per call, never one per node: a trace tree resolves
    every invocation in it together. ``_run`` appends a row per *execution*, so
    an invocation re-produced by five runs has five rows here, and
    ``where_clause`` is display-only audit text (§10) — never parsed, never
    used to decide what a record is.
    """
    ids = list(dict.fromkeys(i for i in invocation_ids if i))
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT ri.invocation_id, run.run_id, run.timestamp, run.where_clause "
        "FROM _run_invocation ri "
        "JOIN _run run ON run.run_id = ri.run_id "
        "WHERE ri.invocation_id IN ({ph})",
        ids,
    )
    out: dict = {}
    for inv_id, run_id, ts, where in rows:
        out.setdefault(inv_id, []).append((run_id, ts, where))
    for runs in out.values():
        runs.sort(key=lambda r: (r[1] or "", r[0] or ""))
    missing = [i for i in ids if i not in out]
    if missing:
        # Not an error: a terminal MATLAB run and any pre-``_run`` database
        # leave invocations nothing ever claimed. Logged so "no runs" is never
        # read as "the join is broken".
        logger.info(
            "runs_for_invocations_batch: %d/%d invocation(s) have no _run row "
            "(produced outside a tracked for_each execution)",
            len(missing),
            len(ids),
        )
    return out


def glue_source_batch(duck, virtual_record_ids) -> dict:
    """Batched :func:`glue_source` — ``{virtual_record_id: {record_id,
    variable_type, chain_names, chain_hash, constant_value, path_input_spec,
    declared_name}}``, with the same lowest-``input_record_id`` tie-break as
    the per-record function.

    Accepts virtual records of every ``GLUE_RECORD_TYPES`` type. A
    **Parameter-fed** hop (a ``CONSTANT_GLUE_TYPE`` record, whose source is a
    constant — see ``provenance_save._write_head_glue_hop``) also reports
    the RAW ``constant_value``; a **PathInput-fed** hop (``PATHINPUT_GLUE_TYPE``)
    reports the PathInput's stored ``path_input_spec``. Both report the
    ``declared_name`` stamped on the hop's input edge. Whether a param is a
    constant, a PathInput or a variable input is decided by the VIRTUAL
    record's own type (``provenance.NON_VARIABLE_INPUT_TYPES``), never
    re-derived from the source here. All three are ``None`` for a variable head.
    """
    ids = list(dict.fromkeys(virtual_record_ids))
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT io.output_record_id, ii.input_record_id, inv.function_name, "
        "inv.function_hash, r.type, c.value_repr, ii.declared_name, ii.param_name, "
        "inv.glue_whole_table "
        "FROM _invocation_output io "
        "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
        "JOIN _invocation_input_current ii ON ii.invocation_id = io.invocation_id "
        "LEFT JOIN _record r ON r.record_id = ii.input_record_id "
        "LEFT JOIN _constant_current c ON c.record_id = ii.input_record_id "
        "WHERE io.output_record_id IN ({ph})",
        ids,
    )
    best: dict = {}
    # {virtual rid: {glue name: {argument: value}}} from the hop's extra-input
    # edges (graph.glue_extra_param). The SOURCE is the GLUE_INPUT_PARAM edge
    # only: an extra is a constant, and the lowest-rid tie-break below would
    # otherwise pick it as the thing the glue reshapes.
    extras: dict = {}
    for (
        out_rid, src_rid, fn_name, fn_hash, src_type, value_repr, declared, param, whole
    ) in rows:
        parsed = parse_glue_extra_param(param)
        if parsed is not None:
            glue_name, arg = parsed
            extras.setdefault(out_rid, {}).setdefault(glue_name, {})[arg] = (
                _safe_literal(value_repr)
            )
            continue
        if param != GLUE_INPUT_PARAM:
            continue
        prev = best.get(out_rid)
        if prev is None or src_rid < prev[0]:
            best[out_rid] = (
                src_rid, fn_name, fn_hash, src_type, value_repr, declared, whole
            )
    out: dict = {}
    for out_rid, (src_rid, fn_name, fn_hash, src_type, value_repr, declared, whole) in (
        best.items()
    ):
        is_const = src_type == CONSTANT_TYPE
        is_pi = src_type == PATHINPUT_TYPE
        out[out_rid] = {
            "record_id": src_rid,
            "variable_type": src_type,
            "chain_names": (fn_name or "").split(GLUE_NAME_SEPARATOR),
            "chain_hash": fn_hash or "",
            "constant_value": _safe_literal(value_repr) if is_const else None,
            "path_input_spec": value_repr if is_pi else None,
            "declared_name": declared if (is_const or is_pi) else None,
            "extras": extras.get(out_rid) or {},
            # _invocation.glue_whole_table; NULL (a non-variable head) is False.
            "whole_table": bool(whole),
        }
    return out


def invocation_call_ids_batch(duck, invocation_ids) -> dict:
    """``{invocation_id: call_id | None}`` — the for_each call site each
    invocation belongs to, reconstructed from its stored wiring.

    ``call_id`` is not a column: it is derived from the call's config
    (``__fn`` / ``__inputs`` / ``__constants`` / ``__distribute`` /
    ``__as_table`` / ``__glue``), and :func:`config_call_id` owns that recipe so
    this reverse direction keeps matching the forward
    ``ForEachConfig.to_call_id``; the fields come from :func:`call_site_cfg`,
    the one backward mapping. Batched — a bounded number of queries however
    many invocations are asked about, because a trace tree resolves them all at
    once (the N+1 rule).

    ``None`` for a glue invocation and for the synthetic ``__save__`` anchor:
    neither is a pipeline step (D5), so neither has a call site.
    """
    ids = list(dict.fromkeys(i for i in invocation_ids if i))
    if not ids:
        return {}
    inv_rows = _chunked_in(
        duck,
        "SELECT invocation_id, function_name, as_table, distribute, across_variants "
        "FROM _invocation WHERE invocation_id IN ({ph})",
        ids,
    )
    glue_invs = glue_invocation_ids(duck)
    steps = [
        row
        for row in inv_rows
        if row[0] not in glue_invs and row[1] != SAVE_FUNCTION_NAME
    ]
    step_ids = [row[0] for row in steps]
    edges_by_inv = invocation_edges_batch(duck, step_ids)
    names_by_inv = path_outputs_batch(duck, step_ids)

    out: dict = {row[0]: None for row in inv_rows}
    for inv_id, fn_name, as_table, distribute, across_variants in steps:
        cfg = call_site_cfg(
            edges_by_inv.get(inv_id) or {},
            as_table=as_table,
            distribute=distribute,
            across_variants=across_variants,
            path_outputs=names_by_inv.get(inv_id),
        )
        out[inv_id] = config_call_id(fn_name, cfg)
    return out


def output_num_batch(duck, record_ids) -> dict:
    """Batched :func:`output_num_for` — ``{record_id: output_num}`` for records
    with a producing invocation (lowest invocation_id wins, mirroring LIMIT 1)."""
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT output_record_id, invocation_id, output_num "
        "FROM _invocation_output WHERE output_record_id IN ({ph})",
        ids,
    )
    best: dict = {}
    out: dict = {}
    for out_rid, inv_id, onum in rows:
        if out_rid not in best or inv_id < best[out_rid]:
            best[out_rid] = inv_id
            out[out_rid] = onum
    return out


# The upstream walk as ONE recursive query (plan B2). ``anc`` holds every record
# reachable from the seeds through variable edges of each record's producing
# invocation (the lowest invocation_id, as producing_invocation_batch picks),
# keyed by record with its SHORTEST distance: ``USING KEY (record_id,
# min(depth))`` keeps one row per record, so a diamond or a cycle never
# multiplies rows. Records at ``max_depth`` are in ``anc`` (their producer and
# edges are read) but not expanded, exactly as the old level-by-level loop did.
# ``UNION`` (not ``UNION ALL``), chosen deliberately: on DuckDB 2.0.1 both
# return the same rows, but a UNION recursion stops once an iteration adds no
# new (record, depth) row, so a cycle ends by itself; UNION ALL goes round the
# cycle until the depth bound (probe 2026-12-08: 5 ms vs 190 ms at 20 000).
_UPSTREAM_ANC_SQL = (
    "WITH RECURSIVE anc(record_id, depth) USING KEY (record_id, min(depth)) AS ("
    " SELECT DISTINCT s.record_id, 0 FROM (SELECT unnest(?::VARCHAR[]) AS record_id) s"
    " UNION"
    " SELECT e.input_record_id, anc.depth + 1"
    " FROM anc"
    " JOIN _invocation_output io ON io.output_record_id = anc.record_id"
    " JOIN scidb_lineage_edge() e ON e.invocation_id = io.invocation_id"
    " WHERE anc.depth < ? AND e.kind = ?"
    "   AND io.invocation_id = (SELECT min(io2.invocation_id) FROM _invocation_output io2"
    "                           WHERE io2.output_record_id = anc.record_id)"
    ")"
)


def _build_upstream_closure(duck, seed_record_ids, max_depth: int = 20):
    """:func:`_read_upstream_closure`, read once per set of seeds and depth
    inside a :func:`current_record_snapshot`: do not change the returned dicts.

    Why: each step of a canvas build walks the same outputs' lineage several
    times (replaced inputs, exclusions, code versions, variant cards): 117
    walks in one build on 2026-12-23
    (``.claude/plan-canvas-refresh-speed.md``)."""
    seeds = sorted(set(seed_record_ids), key=str)
    if not seeds or max_depth < 0:
        return {}, {}, {}, {}, {}, {}
    return _shared_read(
        duck, "upstream_closure", (tuple(seeds), max_depth),
        lambda: _read_upstream_closure(duck, seeds, max_depth),
    )


def _read_upstream_closure(duck, seeds: list, max_depth: int):
    """Load the full upstream subgraph reachable from ``seeds`` into
    in-memory adjacency maps with a fixed number of queries, whatever the depth:
    one recursive query for the reachable records and their producers, one for
    the producers' input edges (classified in SQL by ``scidb_lineage_edge()``),
    and one :func:`glue_source_batch` for Parameter-fed glue values.

    Returns ``(rec_to_inv, inv_constants, inv_var_inputs, inv_fn_hash,
    inv_run_options, rec_type)`` where:

    * ``rec_to_inv``: ``{record_id: (inv_id, fn_name)}`` for produced records
    * ``inv_constants``: ``{inv_id: {f"{fn_name}.{param}": value}}``
    * ``inv_var_inputs``: ``{inv_id: [input_record_id, ...]}`` (variable inputs
      only; constants and PathInput specs excluded — matching
      :func:`invocation_inputs`)
    * ``inv_fn_hash``: ``{inv_id: function_hash}`` — what :func:`code_versions_batch`
      needs, carried here so the two walks share one closure build rather than
      querying the same subgraph twice.
    * ``inv_run_options``: ``{inv_id: label}`` — the invocation's identity-bearing
      run options (``distribute``/``as_table``) as :func:`run_options_label`
      spells them. Same reasoning as ``inv_fn_hash``: a re-run under different
      options is a different invocation writing to the same location, and the
      chain walk is where that becomes visible (:func:`run_options_batch`).
    * ``rec_type``: ``{record_id: variable type}`` for produced records, read in
      the same query. Run-option currency is judged per (function, OUTPUT
      variable) (:func:`current_run_options`), so a chain hop has to know what
      it produced (2026-10-01).

    Together these let a caller reproduce :func:`derived_branch_params` for every
    seed with a pure-Python walk and zero further DB round-trips.
    """
    started = time.perf_counter()
    rec_to_inv: dict = {}
    inv_constants: dict = {}
    inv_var_inputs: dict = {}
    inv_fn_name: dict = {}
    inv_fn_hash: dict = {}
    inv_run_options: dict = {}
    rec_type: dict = {}

    prod_rows = duck.fetchall(
        _UPSTREAM_ANC_SQL + " "
        "SELECT io.output_record_id, io.invocation_id, inv.function_name, "
        "inv.function_hash, inv.distribute, inv.as_table, inv.for_columns, "
        "inv.across_variants, inv.iteration_level, orec.type "
        "FROM anc "
        "JOIN _invocation_output io ON io.output_record_id = anc.record_id "
        "JOIN scidb_invocation() inv ON inv.invocation_id = io.invocation_id "
        "LEFT JOIN _record orec ON orec.record_id = io.output_record_id",
        [seeds, max_depth, EDGE_VARIABLE],
    )
    for (
        out_rid, inv_id, fn_name, fn_hash, distribute, as_table, for_columns,
        across_variants, iteration_level, out_type,
    ) in prod_rows:
        rec_type[out_rid] = out_type
        prev = rec_to_inv.get(out_rid)
        if prev is None or inv_id < prev[0]:
            rec_to_inv[out_rid] = (inv_id, fn_name)
        inv_fn_name[inv_id] = fn_name
        inv_fn_hash[inv_id] = fn_hash
        inv_run_options[inv_id] = run_options_label(
            distribute, as_table, for_columns, across_variants, iteration_level
        )

    chosen = sorted({inv_id for inv_id, _fn in rec_to_inv.values()})
    edge_rows = (
        duck.fetchall(
            "SELECT invocation_id, param_name, input_record_id, kind, value_repr "
            "FROM scidb_lineage_edge() "
            "WHERE invocation_id IN (SELECT unnest(?::VARCHAR[])) "
            "ORDER BY invocation_id, param_name, input_record_id",
            [chosen],
        )
        if chosen
        else []
    )
    for inv_id in chosen:
        inv_var_inputs[inv_id] = []
        inv_constants[inv_id] = {}
    const_glue_src = glue_source_batch(
        duck, [row[2] for row in edge_rows if row[3] == EDGE_CONSTANT_GLUE]
    )
    for inv_id, param_name, in_rid, kind, value_repr in edge_rows:
        if kind == EDGE_VARIABLE:
            # ORDER BY param_name, input_record_id: invocation_inputs' order,
            # so the per-record DFS visits ancestors as derived_branch_params.
            inv_var_inputs[inv_id].append(in_rid)
            continue
        key = f"{inv_fn_name.get(inv_id)}.{param_name}"
        if kind == EDGE_SELECTION:
            inv_constants[inv_id][key] = _selection_label(value_repr)
        elif kind == EDGE_CONSTANT:
            inv_constants[inv_id][key] = _safe_literal(value_repr)
        elif kind == EDGE_CONSTANT_GLUE:
            inv_constants[inv_id][key] = (const_glue_src.get(in_rid) or {}).get(
                "constant_value"
            )
        # EDGE_DISPLAY / EDGE_PATH_INPUT / EDGE_MERGE: nothing to record.

    logger.debug(
        "_build_upstream_closure: %d seed(s) -> %d produced record(s), %d "
        "invocation(s), %d edge(s) in %.1f ms (3 queries, max_depth=%d)",
        len(seeds), len(rec_to_inv), len(chosen), len(edge_rows),
        (time.perf_counter() - started) * 1000, max_depth,
    )
    return rec_to_inv, inv_constants, inv_var_inputs, inv_fn_hash, inv_run_options, rec_type


def branch_params_batch(duck, record_ids, max_depth: int = 20, closure=None) -> dict:
    """Batched :func:`derived_branch_params` — ``{record_id: {fn.param: value}}``.

    Builds the upstream closure once (O(max_depth) bulk queries), then accumulates
    each requested record's branch params with an in-memory walk identical in
    semantics to the per-record version (same DFS order, same last-write-wins on
    a namespaced-key collision), so results match byte-for-byte.

    ``closure`` is a prebuilt :func:`_build_upstream_closure` result that covers
    ``record_ids``, for a caller running several walks over one subgraph
    (``inspect.variant_cards``). Omitted, it is built here.
    """
    seeds = list(dict.fromkeys(record_ids))
    if not seeds:
        return {}
    rec_to_inv, inv_constants, inv_var_inputs, _fn_hash, _run, _types = (
        closure
        if closure is not None
        else _build_upstream_closure(duck, seeds, max_depth)
    )
    out: dict = {}
    for seed in seeds:
        bp: dict = {}
        visited: set = set()
        stack = [(seed, 0)]
        while stack:
            cur, depth = stack.pop()
            if cur in visited or depth > max_depth:
                continue
            visited.add(cur)
            inv = rec_to_inv.get(cur)
            if inv is None:
                continue
            inv_id, _fn_name = inv
            for nkey, value in inv_constants.get(inv_id, {}).items():
                bp[nkey] = value
            for child in inv_var_inputs.get(inv_id, ()):
                stack.append((child, depth + 1))
        out[seed] = bp
    return out


#: Earlier results compared per call and location (:func:`earlier_results`).
_EARLIER_MAX = 8


def earlier_results(
    duck, function_name: str, written: "list[tuple[str, str]]", before: str, level: "list[str]",
) -> "dict[tuple[str, tuple], list[dict]]":
    """What *function_name* had saved, before *before*, where a run then saved
    something: ``{(invocation_id, place): [{type, invocation_id, record_id,
    new_record_id, same_values, same_inputs, same_code, same_options, pairs}]}``,
    one entry per output variable that had a result there. ``pairs``:
    ``[(earlier record, new record)]`` at each location both saved.

    *written*: the run's ``(invocation, output record)`` pairs. *before*: its
    start, on ``_record_save.timestamp``'s clock. *place*: the values of the
    *level* keys, ``""`` where there is none (``run_coverage.place_of``).
    A step that writes several finer locations per call is compared as a whole.

    Which earlier result, when there are several: the one from the very same
    call, else from the same inputs, else the newest one with the same
    settings (:func:`branch_params_batch`: this step's and every earlier
    step's), else the newest. Cleared data has no save, so it is not here."""
    if not written:
        return {}
    names = [function_name]
    renames = duck.fetchall("SELECT old_name, new_name FROM _function_rename")
    for name in names:
        names += [old for old, new in renames if new == name and old not in names]
    place = "concat_ws(chr(31), " + ", ".join(
        [f"COALESCE(CAST(s.\"{k}\" AS VARCHAR), '')" for k in level] or ["''"]
    ) + ")"
    rows = duck.fetchall(
        f"""
        WITH written AS (SELECT unnest(?::VARCHAR[]) AS inv, unnest(?::VARCHAR[]) AS rid),
        cur AS (
            SELECT w.inv, w.rid, r.type, r.schema_id, r.content_hash, {place} AS place
            FROM written w JOIN _record r ON r.record_id = w.rid
            LEFT JOIN _schema s ON s.schema_id = r.schema_id
        ),
        old AS (
            SELECT io.invocation_id AS inv, r.type, r.schema_id, {place} AS place,
                   max(rs.timestamp) AS saved_at,
                   arg_max(r.record_id, rs.timestamp) AS rid,
                   arg_max(r.content_hash, rs.timestamp) AS content_hash
            FROM _invocation i
            JOIN _invocation_output io ON io.invocation_id = i.invocation_id
            JOIN _record r ON r.record_id = io.output_record_id
            JOIN _record_save rs ON rs.record_id = r.record_id
            LEFT JOIN _schema s ON s.schema_id = r.schema_id
            WHERE i.function_name IN (SELECT unnest(?::VARCHAR[]))
              AND r.type IN (SELECT type FROM cur) AND rs.timestamp < ?
            GROUP BY ALL
        ),
        cur_values AS (
            SELECT inv, type, place, min(rid) AS rid,
                   list_sort(list(COALESCE(schema_id, -1) || ':' || COALESCE(content_hash, rid))) AS vals,
                   list({{'sid': schema_id, 'rid': rid}} ORDER BY schema_id) AS at
            FROM cur GROUP BY ALL
        ),
        old_values AS (
            SELECT inv, type, place, min(rid) AS rid, max(saved_at) AS saved_at,
                   list_sort(list(COALESCE(schema_id, -1) || ':' || COALESCE(content_hash, rid))) AS vals,
                   list({{'sid': schema_id, 'rid': rid}} ORDER BY schema_id) AS at
            FROM old GROUP BY ALL
        ),
        pairs AS (
            SELECT DISTINCT c.inv, c.type, c.place, o.inv AS old_inv
            FROM cur c JOIN old o ON o.type = c.type AND o.schema_id IS NOT DISTINCT FROM c.schema_id
                                 AND o.place = c.place
        ),
        wiring AS (
            SELECT ii.invocation_id AS inv,
                   list_sort(list(ii.param_name || '=' || ii.input_record_id || COALESCE(ii.selector, ''))) AS inputs,
                   list_sort(list(ii.param_name || '=' || ii.input_record_id)
                             FILTER (WHERE r.type = {_lit(CONSTANT_TYPE)})) AS constants,
                   list_sort(list(DISTINCT ii.param_name || '=' || r.type)) AS types
            FROM _invocation_input ii LEFT JOIN _record r ON r.record_id = ii.input_record_id
            WHERE ii.invocation_id IN (SELECT inv FROM pairs UNION SELECT old_inv FROM pairs)
            GROUP BY ii.invocation_id
        ),
        opts AS (
            SELECT invocation_id AS inv, function_hash,
                   list_value(CAST(as_table AS VARCHAR), distribute, CAST(for_columns AS VARCHAR),
                              CAST(across_variants AS VARCHAR),
                              CAST(list_sort(iteration_level) AS VARCHAR)) AS options
            FROM scidb_invocation()
        )
        SELECT p.inv, p.type, p.place, p.old_inv, ov.rid, cv.rid,
               cv.vals = ov.vals AS same_values,
               p.inv = p.old_inv OR wc.inputs IS NOT DISTINCT FROM wo.inputs AS same_inputs,
               oc.function_hash IS NOT DISTINCT FROM oo.function_hash AS same_code,
               oc.options IS NOT DISTINCT FROM oo.options AS same_options,
               ov.at, cv.at
        FROM pairs p
        JOIN cur_values cv ON cv.inv = p.inv AND cv.type = p.type AND cv.place = p.place
        JOIN old_values ov ON ov.inv = p.old_inv AND ov.type = p.type AND ov.place = p.place
        JOIN opts oc ON oc.inv = p.inv JOIN opts oo ON oo.inv = p.old_inv
        LEFT JOIN wiring wc ON wc.inv = p.inv LEFT JOIN wiring wo ON wo.inv = p.old_inv
        QUALIFY row_number() OVER (
            PARTITION BY p.inv, p.type, p.place
            ORDER BY p.inv = p.old_inv DESC, same_inputs DESC,
                     wc.constants IS NOT DISTINCT FROM wo.constants DESC,
                     wc.types IS NOT DISTINCT FROM wo.types DESC, ov.saved_at DESC
        ) <= {_EARLIER_MAX}
        ORDER BY p.inv, p.type, p.place,
                 p.inv = p.old_inv DESC, same_inputs DESC,
                 wc.constants IS NOT DISTINCT FROM wo.constants DESC,
                 wc.types IS NOT DISTINCT FROM wo.types DESC, ov.saved_at DESC
        """,  # noqa: S608
        [[i for i, _r in written], [r for _i, r in written], names, before],
    )
    found: dict[tuple, list[dict]] = {}
    for inv, out_type, at, old_inv, old_rid, rid, values, inputs, code, options, old_at, new_at in rows:
        key = (inv, tuple(at.split(chr(31))) if level else (), out_type)
        found.setdefault(key, []).append({
            "type": out_type, "invocation_id": old_inv, "record_id": old_rid, "new_record_id": rid,
            "same_values": values, "same_inputs": inputs, "same_code": code, "same_options": options,
            "pairs": _paired(old_at, new_at),
        })
    unsure = [f for f in found.values() if len(f) > 1 and not f[0]["same_inputs"]]
    settings = branch_params_batch(
        duck, {r for f in unsure for e in f for r in (e["record_id"], e["new_record_id"])}
    )
    for entries in unsure:  # newest first among equals, so the first match wins
        want = settings.get(entries[0]["new_record_id"])
        entries.sort(key=lambda e: settings.get(e["record_id"]) != want)
    out: dict[tuple, list[dict]] = {}
    for (inv, at, _type), entries in found.items():
        out.setdefault((inv, at), []).append(entries[0])
    return out


def _paired(old_at: "list[dict]", new_at: "list[dict]") -> "list[tuple[str, str]]":
    """``[(earlier record, new record)]`` at each location both have."""
    was = {r["sid"]: r["rid"] for r in old_at}
    return [(was[r["sid"]], r["rid"]) for r in new_at if r["sid"] in was]


def any_output_deleted(duck, invocation_ids) -> bool:
    """Whether the data of some result of these calls was cleared or deleted
    since: what a run did there can no longer be told."""
    return bool(_chunked_in(
        duck,
        "SELECT 1 FROM _invocation_output io WHERE io.invocation_id IN ({ph}) "
        "AND NOT EXISTS (SELECT 1 FROM _record_save rs WHERE rs.record_id = io.output_record_id) LIMIT 1",
        invocation_ids,
    ))


def input_versions(duck, invocation_ids) -> "dict[str, list[str]]":
    """The settings that tell apart several versions of one input at one
    location, among these calls: ``{"fn.param": [values]}``."""
    here: dict[tuple, set[str]] = {}
    for param, schema_id, rid in _chunked_in(
        duck,
        "SELECT ii.param_name, r.schema_id, r.record_id FROM _invocation_input ii "
        "JOIN _record r ON r.record_id = ii.input_record_id "
        "WHERE ii.invocation_id IN ({ph}) AND r.schema_id IS NOT NULL",
        invocation_ids,
    ):
        here.setdefault((param, schema_id), set()).add(rid)
    several = [rids for rids in here.values() if len(rids) > 1]
    settings = branch_params_batch(duck, {r for rids in several for r in rids})
    out: dict[str, set[str]] = {}
    for rids in several:
        for name in {n for r in rids for n in settings.get(r, {})}:
            values = {str(settings.get(r, {}).get(name)) for r in rids}
            if len(values) > 1:
                out.setdefault(name, set()).update(values)
    return {name: sorted(values) for name, values in sorted(out.items())}


@dataclass(frozen=True)
class InputChange:
    """One way the inputs of two calls differ. ``text`` says it, except for an
    argument that got newer records of one variable: then ``pairs`` holds
    ``(earlier record, new record)`` at each location, and what differs in them
    is ``value_changes``' to say."""

    param: str
    text: str = ""
    variable: str = ""
    pairs: "tuple[tuple[str, str], ...]" = ()
    #: The argument's recorded column selection, or None: the whole variable.
    selector: "str | None" = None


def input_changes(duck, pairs: "list[tuple[str, str]]") -> "dict[tuple[str, str], list[InputChange]]":
    """What differs between the inputs of two calls, per ``(call, earlier
    call)``: ``cutoff: 20 → 30``, or the records an argument now reads."""
    from scidb.provenance.graph import parse_path_input_spec

    ids = list(dict.fromkeys(i for pair in pairs for i in pair))
    edges = invocation_edges_batch(duck, ids)
    options = invocation_run_options_batch(duck, ids)
    places = record_places(duck, {v["record_id"] for e in edges.values() for v in e.get("var_inputs") or []})
    out = {}
    for new, old in dict.fromkeys(pairs):
        now, was = edges.get(new, {}), edges.get(old, {})
        said: dict[str, str] = {}
        newer: list[InputChange] = []
        a, b = now.get("constants") or {}, was.get("constants") or {}
        for p in sorted({*a, *b}):
            if (p in a) != (p in b) or (p in a and repr(a[p]) != repr(b[p])):
                said[p] = f"{p}: {_shown(b, p)} → {_shown(a, p)}"
        records = [_records_by_param(e) for e in (now, was)]
        for p in sorted({*records[0], *records[1]} - set(said)):
            (types, rids), (old_types, old_rids) = (r.get(p, (set(), set())) for r in records)
            if types != old_types:
                said[p] = f"{p}: {' + '.join(sorted(old_types)) or 'nothing'} → {' + '.join(sorted(types)) or 'nothing'}"
            elif len(rids) != len(old_rids):
                said[p] = f"{p}: combines {len(rids)} results, was {len(old_rids)}"
            elif rids != old_rids:
                was_at = {places[r][1]: r for r in old_rids if r in places}
                matched = tuple(
                    (was_at[places[r][1]], r) for r in sorted(rids - old_rids)
                    if r in places and places[r][1] in was_at
                )
                said[p] = ""
                newer.append(InputChange(p, "", " + ".join(sorted(types)), matched, (now.get("selectors") or {}).get(p)))
        for part, words in (("path_inputs", "another file path"), ("selectors", "a different part of the data is used")):
            a, b = now.get(part) or {}, was.get(part) or {}
            for p in sorted({*a, *b} - set(said)):
                if a.get(p) != b.get(p):
                    names = [(parse_path_input_spec(x.get(p)) or {}).get("name") for x in (b, a)]
                    named = part == "path_inputs" and all(names) and names[0] != names[1]
                    said[p] = f"{p}: {names[0]} → {names[1]}" if named else f"{p}: {words}"
        labels = [options.get(i, "") for i in (new, old)]
        if labels[0] != labels[1]:
            now_only, old_only = distinguishing_run_options(labels)
            said["run options"] = f"run settings: {old_only or 'default'} → {now_only or 'default'}"
        texts = [InputChange(p, t) for p, t in said.items() if t]
        out[(new, old)] = [*texts, *newer] or [InputChange("", "a run setting changed")]
    return out


def _shown(values: dict, param: str) -> str:
    text = str(values[param]) if param in values else "not set"
    return text if len(text) <= 60 else text[:59] + "…"


def _records_by_param(edges: dict) -> dict:
    out: dict[str, tuple[set, set]] = {}
    for v in edges.get("var_inputs") or []:
        types, rids = out.setdefault(v["param_name"], (set(), set()))
        types.add(str(v["variable_type"]))
        rids.add(v["record_id"])
    return out


def replaced_inputs(duck) -> dict[str, dict[str, str]]:
    """``{invocation_id: {"fn.argument": why}}``: every step that ran with a
    Parameter value no longer in use. THE rule
    (``.claude/plan-replaced-values-do-not-flow.md``): the Parameter feeding
    the argument, as declared now, does not hold the value, or it is unticked,
    or the function no longer takes the argument (a canvas says what it takes).

    Which Parameter that is: the one(s) wired in now when the canvas says
    (``store.canvas_facts``), else the one the step recorded by NAME (two steps
    of one function may be fed by two Parameters: ``read_excel``'s
    ``sheet_name``). So a rewired step drops its old Parameter's values, and a
    renamed Parameter keeps its own. An undeclared Parameter, or a plain
    constant (no name recorded), is never replaced while its argument exists:
    nothing says so.
    One small query when nothing is, and one read per canvas build
    (:func:`_shared_read`): do not change the returned dicts."""
    return _shared_read(duck, "replaced_inputs", None, lambda: _read_replaced_inputs(duck))


def _read_replaced_inputs(duck) -> dict[str, dict[str, str]]:
    """:func:`replaced_inputs`, read from the database."""
    from scidb.project.entities import declared_parameters, is_declared_value
    from scidb.store import canvas_facts

    declared = declared_parameters()
    facts = canvas_facts.current()
    arguments = facts.get("arguments") or {}
    if not declared and not arguments:
        return {}
    fed_by = facts.get("fed_by") or {}
    unused = facts.get("unused") or {}
    made = (
        "FROM _invocation_input_current ii "
        "JOIN _invocation inv ON inv.invocation_id = ii.invocation_id "
        "JOIN _constant_current c ON c.record_id = ii.input_record_id "
        "LEFT JOIN _invocation_output io ON io.invocation_id = ii.invocation_id "
        "LEFT JOIN _record r ON r.record_id = io.output_record_id "
        "WHERE (ii.declared_name IS NOT NULL "
        "OR inv.function_name IN (SELECT unnest(?::VARCHAR[])))"
    )
    asked = [sorted(arguments)]
    columns = "inv.function_name, ii.param_name, ii.declared_name, c.value_repr, r.type"

    def why(fn, param, name, text, output) -> "str | None":
        if fn in arguments and param not in arguments[fn]:
            return f"{name or param} = {text} ('{param}' is no longer an argument)"
        if name is None:
            return None
        feeding = fed_by.get(output, {}).get(f"{fn}.{param}") or [name]
        known = [n for n in feeding if n in declared]
        if not known:
            return None
        recorded = _safe_literal(text)
        held = [
            (n, v) for n in known for v in declared[n].values
            if text == repr(v) or is_declared_value(recorded, v)
        ]
        if any(str(v) not in unused.get(n, ()) for n, v in held):
            return None
        now = "unticked" if held else "replaced" if name in known else f"now fed by {', '.join(known)}"
        return f"{name} = {text} ({now})"

    stale = {
        row: reason
        for row in duck.fetchall(f"SELECT DISTINCT {columns} {made}", asked)
        if (reason := why(*row))
    }
    if not stale:
        return {}
    out: dict[str, dict[str, str]] = {}
    in_use: set[tuple[str, str]] = set()
    for inv, *row in duck.fetchall(f"SELECT DISTINCT ii.invocation_id, {columns} {made}", asked):
        key, reason = f"{row[0]}.{row[1]}", stale.get(tuple(row))
        if reason is None:
            in_use.add((inv, key))  # another of its outputs still uses it
        else:
            out.setdefault(inv, {})[key] = reason
    for inv, key in in_use:
        out.get(inv, {}).pop(key, None)
    return {inv: keys for inv, keys in out.items() if keys}


def _replaced_invocations(duck, named: "dict | None" = None) -> dict[str, str]:
    """``{invocation_id: why}`` of :func:`replaced_inputs`, without the inputs
    *named* asks for, and with glue seen through: a Parameter fed through glue
    is recorded on the glue's own invocation, and the step that consumed its
    output is the one in the pipeline. Shared like :func:`replaced_inputs`."""
    keep = frozenset(named or {})
    return _shared_read(
        duck, "replaced_invocations", keep, lambda: _read_replaced_invocations(duck, keep)
    )


def _read_replaced_invocations(duck, keep: frozenset) -> dict[str, str]:
    """:func:`_replaced_invocations`, without the ``fn.argument`` keys in *keep*."""
    hits: dict[str, str] = {}
    for inv, keys in replaced_inputs(duck).items():
        why_not = [why for key, why in keys.items() if key not in keep]
        if why_not:
            hits[inv] = why_not[0]
    if hits:
        for hop, consumer in duck.fetchall(
            "SELECT io.invocation_id, ii.invocation_id FROM _invocation_output io "
            "JOIN _record r ON r.record_id = io.output_record_id "
            "JOIN _invocation_input_current ii ON ii.input_record_id = io.output_record_id "
            "WHERE io.invocation_id IN (SELECT unnest(?::VARCHAR[])) "
            "AND r.type IN (SELECT unnest(?::VARCHAR[]))",
            [sorted(hits), list(GLUE_RECORD_TYPES)],
        ):
            hits.setdefault(consumer, hits[hop])
    return hits


def replaced_value_records(
    duck, record_ids, *, named: "dict | None" = None, max_depth: int = 20
) -> set[str]:
    """Which of *record_ids* have, anywhere up their chain, a step that ran with
    a value no longer in use (:func:`replaced_inputs`). *named* is
    ``{fn.param: value}`` a pin asks for by name; those are kept."""
    ids = list(dict.fromkeys(record_ids))
    hits = _replaced_invocations(duck, named) if ids else {}
    if not hits:
        return set()

    rec_to_inv, _constants, inv_inputs, *_ = _build_upstream_closure(duck, ids, max_depth)
    verdict: dict[str, "str | None"] = {}

    def why(rid: str) -> "str | None":
        if rid not in verdict:
            verdict[rid] = None
            producer = rec_to_inv.get(rid)
            if producer is not None:
                inv = producer[0]
                verdict[rid] = hits.get(inv) or next(
                    (w for parent in inv_inputs.get(inv, ()) if (w := why(parent))), None
                )
        return verdict[rid]

    out = {rid for rid in ids if why(rid)}
    if out:
        logger.info(
            "replaced_value_records: %d of %d record(s) left out: %s",
            len(out),
            len(ids),
            sorted({verdict[rid] for rid in out}),
        )
    return out


def run_options_label(
    distribute, as_table, for_columns=None, across_variants=None, iteration_level=None
) -> str:
    """One string for an invocation's identity-bearing run options.

    ``distribute`` and ``as_table`` are the two ``for_each`` flags folded into
    ``invocation_id`` (``provenance.compute_invocation_id``): flipping either
    names a *different* run, and a re-run under different options writes a
    second record to the same schema location. This is the label those records
    are told apart by — in ``is_latest``, in the ``Run:<fn>`` plot axis, and in
    ``Variant(..., run_options=...)`` — so it is spelled exactly once, here.

    ``distribute=false`` / ``distribute=true``, with ``, as_table=[a, b]``
    appended only when something is aggregated — the common no-options case
    reads as ``distribute=false`` rather than as an empty string, because it is
    a level a user will see in a dropdown next to its alternative.

    ``for_columns=[param]`` joins them (2026-09-19). It is an execution MODE
    like its two siblings — "run the function once per column and reassemble"
    — and it was the only one not reported anywhere, which is how it stayed
    invisible while being silently dropped. Unlike them it is NOT a separate
    identity term: the per-param selector already carries ``iterate`` and
    ``compute_invocation_id`` folds that in, so adding it again would count
    one fact twice. It IS in this label, because two records at one location
    — one per-column, one whole-table — are different runs a reader has to be
    able to tell apart.

    ``across_variants=[param]`` (2026-09-20): the input pooled every variant
    group into the one call (``AcrossVariants``) instead of one call per
    group. Stored on ``_invocation.across_variants`` and folded into
    ``invocation_id`` like its siblings — it cannot be derived from the
    edges, since a pooled call and a one-group split call write the same
    ones.

    ``iteration_level`` (2026-10-01): the schema keys the call iterated, as
    ``level=subject/trial``, or ``level=(one call)`` for a call over the whole
    dataset. Folded into ``invocation_id`` like ``distribute``, because nothing
    on the edges says it (a PathInput-only loader run per subject and run once
    write the same edges). ``None``, the value for an activity with no level
    (glue, ``__save__``), adds nothing. docs/claude/iteration-level-identity.md.
    """
    names = sorted(str(x) for x in (as_table or ()))
    per_col = sorted(str(x) for x in (for_columns or ()))
    pooled = sorted(str(x) for x in (across_variants or ()))
    from scifor.distribute import distribute_option

    # A stated target reads as itself (``distribute=trial``, 2026-12-06).
    distribute = distribute_option(distribute)
    label = (
        f"distribute={distribute}"
        if isinstance(distribute, str)
        else f"distribute={'true' if distribute else 'false'}"
    )
    if names:
        label += f", as_table=[{', '.join(names)}]"
    if per_col:
        label += f", for_columns=[{', '.join(per_col)}]"
    if pooled:
        label += f", across_variants=[{', '.join(pooled)}]"
    level = level_term(iteration_level)  # sorted: a level is a set of keys
    if level is not None:
        label += f", level={'/'.join(level) if level else '(one call)'}"
    return label


def run_options_label_parts(label) -> frozenset:
    """A run-options label as its parts: ``"distribute=false, as_table=[a, b],
    level=subject"`` → ``{"distribute=false", "as_table=[a, b]",
    "level=subject"}``. Commas inside ``[...]`` belong to their part."""
    parts, depth, current = [], 0, []
    for ch in str(label or ""):
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth = max(depth - 1, 0)
        if ch == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
            continue
        current.append(ch)
    if current:
        parts.append("".join(current).strip())
    return frozenset(p for p in parts if p)


def distinguishing_run_options(labels) -> list[str]:
    """For each :func:`run_options_label`, the parts that tell it apart from
    the others, in label order: what a short list of variants prints.

    A part every label has is dropped, and so is ``distribute=false``, the
    plain case: ``["distribute=false", "distribute=group"]`` gives
    ``["", "distribute=group"]``. Different labels always stay different,
    because every label states ``distribute``.
    """
    labels = [str(label or "") for label in labels]
    parts = [run_options_label_parts(label) for label in labels]
    shared = frozenset.intersection(*parts) if parts else frozenset()
    return [
        ", ".join(sorted(own - shared - {"distribute=false"}, key=label.index))
        for label, own in zip(labels, parts, strict=True)
    ]


#: Label parts that are OMITTED when empty, and the value that omission means.
#: ``level`` is not here: a pin that omits it matches ANY level (see below).
_LABEL_DEFAULTS = {"as_table": "[]", "for_columns": "[]", "across_variants": "[]"}
_LEVEL_PART = "level"


def _label_fields(label) -> dict:
    fields: dict = {}
    for part in run_options_label_parts(label):
        key, _sep, value = part.partition("=")
        fields[key.strip()] = value.strip()
    return fields


def run_options_label_matches(pin, label) -> bool:
    """Whether a run-options PIN names a recorded LABEL.

    THE one rule, read by the loader's run-options filter
    (``database._filter_records_by_run_options``) and by the variant cards'
    overlap check, so a card can never call a selection exact that the loader
    would widen.

    **Exact, except that a pin naming no ``level`` matches any level.** Every
    other part compares as the label spells it, with an omitted
    ``as_table`` / ``for_columns`` / ``across_variants`` meaning "none". So
    ``"distribute=false"`` still does NOT match ``"distribute=false,
    as_table=[df], …"``: a plain pin must not widen to the aggregating variant
    (``scistackplotdb/tests/test_run_option_variants.py`` pins exactly that).
    The level exception exists because labels carry ``level=…`` since
    2026-10-01, and every pin written as ``run_options="distribute=true"``
    would otherwise have stopped matching anything.
    """
    if label is None or pin is None:
        return False
    want = _label_fields(pin)
    have = _label_fields(label)
    if not want:
        return False
    for key in (set(want) | set(have)) - {_LEVEL_PART}:
        default = _LABEL_DEFAULTS.get(key)
        if want.get(key, default) != have.get(key, default):
            return False
    if _LEVEL_PART in want and _level_value(want[_LEVEL_PART]) != _level_value(
        have.get(_LEVEL_PART)
    ):
        return False
    return True


def _level_value(value: "str | None") -> "str | None":
    """A label's ``level=`` value with its keys sorted, so a pin written in
    dataset order (``level=subject/session``, before 2026-12-06) still names
    the sorted label (``level=session/subject``)."""
    if value is None or value == "(one call)":
        return value
    return "/".join(sorted(value.split("/")))


def invocation_run_options_batch(duck, invocation_ids) -> dict:
    """``{invocation_id: run_options_label}`` for the given invocations."""
    ids = list(dict.fromkeys(invocation_ids))
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT invocation_id, distribute, as_table, for_columns, across_variants, "
        "iteration_level FROM scidb_invocation() WHERE invocation_id IN ({ph})",
        ids,
    )
    return {
        inv_id: run_options_label(dist, at, fc, av, lvl)
        for inv_id, dist, at, fc, av, lvl in rows
    }


def run_option_axes(duck, fn_names) -> dict:
    """``{fn_name: [label, ...]}`` for functions that have been invoked under
    **more than one** run-option set — the run-options counterpart of
    :func:`code_version_ordinals`, with the same omission rule: a function
    that only ever ran one way is not an axis and is absent, so a caller can
    treat presence as "this is a real choice".

    Labels are sorted for stable presentation; there is no ordinal here because
    run options have no version order — ``distribute=true`` is not "newer"
    than ``distribute=false``, it is different. Which one is *current* at a
    location is answered by ``is_latest``, not by the label.
    """
    names = sorted({n for n in fn_names if n and n != SAVE_FUNCTION_NAME})
    if not names:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT DISTINCT function_name, distribute, as_table, for_columns, "
        "across_variants, iteration_level FROM scidb_invocation() "
        "WHERE function_name IN ({ph})",
        names,
    )
    labels: dict = {}
    for fn_name, dist, at, fc, av, lvl in rows:
        labels.setdefault(fn_name, set()).add(run_options_label(dist, at, fc, av, lvl))
    out = {fn: sorted(levels) for fn, levels in labels.items() if len(levels) > 1}
    if out:
        logger.info(
            "run_option_axes: %d function(s) ran under >1 run-option set — "
            "records differing only by distribute/as_table are distinguishable "
            "through them: %s",
            len(out),
            "; ".join(f"{fn} {levels}" for fn, levels in sorted(out.items())),
        )
    return out


def current_run_options(duck, fn_names) -> dict:
    """``{(fn_name, output_type, scope): label}`` — the run-option set each function was **most
    recently run under** within each key scope (``""``: a run in none), judged by the newest ``_record_save`` among the
    outputs of its invocations. Read from ``scidb_current_run_options()``
    (:func:`current_record_macros`, plan B3), the same answer the current-record
    rule compares against; the label is :func:`run_options_label`'s.

    **Per key scope** since 2026-12-23: a run within ``task = STS`` replaces
    nothing at ``task = 6MWT``. Until then one tab run over other keys hid
    another tab's results. Which of these rows judges a record is
    ``scidb_run_option_stale``'s rule.

    This is what "current" means for run options, and inside a scope it is
    deliberately **per function, not per schema location** — the opposite scope from code
    versions. A code edit is re-run incrementally, subject by subject, and a
    subject never re-run under the newest body should keep contributing its
    own newest record. A run-option flip is different in kind: it changes what
    a record MEANS (a ``distribute=true`` slice vs. the whole file dumped at
    every trial), so an older option set is stale everywhere — including at
    locations the newer run never produced. Observed 2026-09-14: a loader run
    non-distributed over trials 1–4 (discovery said four), then distributed
    (the file held three); per-location "latest" kept the whole-file record
    at every trial 4 as "current" and the figure mixed the two.

    Only functions in ``fn_names`` that have any saved output appear.

    **Keyed by (function, OUTPUT variable)** since 2026-10-01: ``{(fn_name,
    output_type): label}``. Two runs of one function that write the same
    variable under different options are rivals, and the newer wins, which is
    the trial-4 case above and the 2026-10-01 ``DemographicsTable`` case (one
    loader run per subject, then once). But the iteration level made
    "different run options" common: one generic function used by two canvas
    nodes at two levels, writing two different variables, would otherwise mark
    one node's every record superseded and empty every load of it.
    """
    names = sorted({n for n in fn_names if n and n != SAVE_FUNCTION_NAME})
    if not names:
        return {}
    rows = duck.fetchall(
        "SELECT function_name, output_type, scope, distribute, as_table, for_columns, "
        f"across_variants, iteration_level FROM {CURRENT_RUN_OPTIONS_MACRO}() "
        "WHERE function_name IN (SELECT unnest(?::VARCHAR[]))",
        [names],
    )
    return {
        (fn_name, out_type, scope): run_options_label(dist, at, fc, av, lvl)
        for fn_name, out_type, scope, dist, at, fc, av, lvl in rows
    }


def run_option_superseded_records(duck, record_ids) -> set:
    """Which of ``record_ids`` were built under a run-option set their producing
    function has since been re-run away from — ``{record_id, ...}``. Read from
    ``scidb_record_variant()``'s ``run_option_stale`` (plan B3), the rule the
    current-record view applies (:func:`current_record_ids`, rule 2).

    **One owner for the global run-option rule.** It was written out twice and
    needed in three places, and the third (node state) never got it: until
    2026-09-22 ``current_records_by_schema_batch`` enumerated records that
    :meth:`database.DatabaseManager._find_record` drops, so the expected-
    invocation predictor built work from records no run would ever load, that
    work could never be done, and a step that had run to completion read red
    forever (`node grSides: red — 130 expected invocation(s) not present`,
    unchanged across four clean re-runs).

    Judged **per function, within the run's key scope** — see :func:`current_run_options` for why
    that is the right scope and the opposite of the code-version rule. The
    per-LOCATION family rule (rule 1 of :func:`current_record_ids`) is a
    separate, finer thing.

    Scope is the record's **direct producer**, matching the load path exactly —
    node state's whole job is to predict what a load will hand the next run, so
    a broader rule here would make it disagree in the other direction.
    :func:`variant_identity_batch` deliberately applies the same test over the
    whole upstream *chain*: it answers a display question ("may these two
    coexist on screen?"), where an upstream flip does make a record stale. That
    difference is intentional; do not merge them without deciding which
    question node state is asking.
    """
    rids = list(dict.fromkeys(record_ids))
    if not rids:
        return set()
    rows = _shared_read(
        duck, "run_option_stale", tuple(sorted(rids)),
        lambda: duck.fetchall(
            f"SELECT record_id FROM {RECORD_VARIANT_MACRO}(record_ids := ?::VARCHAR[]) "
            "WHERE run_option_stale",
            [rids],
        ),
    )
    stale = {rid for (rid,) in rows}
    if stale:
        # DEBUG, not INFO: node state calls this per variable per canvas
        # refresh, so an INFO line here is a per-refresh multiple — the shape
        # that made scistack.log 24 MB (2026-09-22).
        logger.debug(
            "run_option_supersession: %d of %d record(s) were built under a "
            "superseded run-option set",
            len(stale),
            len(rids),
        )
    return stale


def chain_batch(duck, record_ids, max_depth: int = 20, closure=None) -> dict:
    """``{record_id: {"code": {fn_name: fn_hash}, "run": {fn_name: label}}}`` —
    every function in a record's upstream chain, including the one that
    produced it directly, with the code it ran and the run options it ran under.

    The chain counterpart to :func:`branch_params_batch`, and deliberately the
    same shape of walk over the same closure. Constants have accumulated
    upstream since the beginning; code versions did not, and that asymmetry is a
    correctness bug rather than a gap in polish: two records that differ *only*
    by the version of some upstream function arrive at the display layer
    indistinguishable and overplot as replicates. Run options had the same gap
    one axis over (2026-09-14: a ``distribute=false`` run and a
    ``distribute=true`` re-run of one loader, same code, same constants, two
    records per trial, drawn on top of each other) — hence both are collected
    from one walk rather than two.

    :func:`producing_function_versions_batch` answers the one-hop question
    ("which code made this record?") and is still the right read for labelling a
    single production step. This answers the transitive one ("which code is this
    record made *of*?"), which is what a figure spanning several pipeline layers
    needs. See ``docs/claude/variant-selection.md`` §2.

    Excluded, matching every other function-enumerating query here: the synthetic
    ``__save__`` anchor, and invocations with an empty ``function_hash``.

    A function appearing at two depths of one chain contributes a single entry.
    That is not a collision — the same function at the same version has the same
    hash, so there is nothing to disambiguate. Should a function genuinely run at
    two *different* versions within one chain, the shallower (later-applied) one
    wins, matching ``branch_params``' last-write-wins on a key collision.

    ``closure``: as in :func:`branch_params_batch`.
    """
    seeds = list(dict.fromkeys(record_ids))
    if not seeds:
        return {}
    rec_to_inv, _consts, inv_var_inputs, inv_fn_hash, inv_run, rec_type = (
        closure
        if closure is not None
        else _build_upstream_closure(duck, seeds, max_depth)
    )
    out: dict = {}
    for seed in seeds:
        code: dict = {}
        run: dict = {}
        run_type: dict = {}
        visited: set = set()
        # Depth-ordered so a shallower occurrence of a function overwrites a
        # deeper one rather than the reverse (BFS, unlike branch_params' DFS —
        # which is free to use a stack because its keys are already namespaced
        # per invocation and cannot collide across depths).
        frontier = [seed]
        depth = 0
        while frontier and depth <= max_depth:
            next_frontier: list = []
            for cur in frontier:
                if cur in visited:
                    continue
                visited.add(cur)
                inv = rec_to_inv.get(cur)
                if inv is None:
                    continue
                inv_id, fn_name = inv
                fn_hash = inv_fn_hash.get(inv_id)
                if fn_name != SAVE_FUNCTION_NAME and fn_hash:
                    code.setdefault(fn_name, fn_hash)
                    run.setdefault(fn_name, inv_run.get(inv_id))
                    run_type.setdefault(fn_name, rec_type.get(cur))
                next_frontier.extend(inv_var_inputs.get(inv_id, ()))
            frontier = next_frontier
            depth += 1
        # `run_type`: the variable each hop PRODUCED on this chain, the other
        # half of the key run-option currency is judged by (function, output
        # variable: current_run_options, 2026-10-01).
        out[seed] = {"code": code, "run": run, "run_type": run_type}
    return out


def code_versions_batch(duck, record_ids, max_depth: int = 20) -> dict:
    """``{record_id: {fn_name: fn_hash}}`` — the code half of :func:`chain_batch`.

    Kept as the name every existing caller uses; see :func:`chain_batch` for the
    walk and its rules.
    """
    chains = chain_batch(duck, record_ids, max_depth)
    return {rid: chain["code"] for rid, chain in chains.items()}


def run_options_batch(duck, record_ids, max_depth: int = 20) -> dict:
    """``{record_id: {fn_name: label}}`` — the run-options half of
    :func:`chain_batch`: for every upstream function, the
    :func:`run_options_label` it ran under on the way to this record."""
    chains = chain_batch(duck, record_ids, max_depth)
    return {rid: chain["run"] for rid, chain in chains.items()}


def function_source(duck, function_hash: str) -> dict:
    """The code behind a stored ``function_hash`` →
    ``{"entry": name_or_None, "units": {unit_name: source_text}}``.

    Empty ``units`` means **not captured**, never "no code": source capture
    started partway through this project's life and MATLAB does not supply it at
    all yet, so old records legitimately have none. Callers must distinguish the
    two — offering to re-run a version whose source was never stored is the one
    thing this API must not enable.

    ``units`` is the whole closure the hash covers, not just the entry point:
    the Python hash is recursive over user-defined callees, so the helpers are
    part of what it identifies. ``entry`` names the function the hash is filed
    under, which is the one a reader wants shown first.
    """
    if not function_hash:
        return {"entry": None, "units": {}}
    rows = duck.fetchall(
        "SELECT unit_name, unit_source, is_entry FROM _function_source "
        "WHERE function_hash = ? ORDER BY unit_name",
        [function_hash],
    )
    units = {name: source for name, source, _is_entry in rows}
    entry = next((name for name, _s, is_entry in rows if is_entry), None)
    return {"entry": entry, "units": units}


#: How many characters of a code hash name a version. Git's short-hash length:
#: long enough that two versions of one function do not collide in practice,
#: short enough to read in a chip. :func:`code_version_labels` lengthens it
#: when they do collide.
CODE_LABEL_LENGTH = 7


def code_version_labels(hashes) -> dict:
    """``{function_hash: label}`` — THE name of a code version: the start of
    its hash, :data:`CODE_LABEL_LENGTH` characters, longer only where two of
    *hashes* share that start.

    The one owner of the label (user, 2026-12-17). Versions used to be
    numbered ``v1``/``v2``/… by first save, and the number moved whenever an
    older version's records were deleted: "why do I see v2 and v3, where is
    v1" was a question about the label, not about the data. A hash names the
    code itself, so it is the same on every machine and after every clear.

    The label carries NO order. Oldest-first is the order of
    :func:`function_versions`' list (by first save); nothing may sort labels
    to find the newest.
    """
    known = sorted({h for h in hashes if h})
    out: dict = {}
    for h in known:
        n = CODE_LABEL_LENGTH
        while n < len(h) and any(o != h and o.startswith(h[:n]) for o in known):
            n += 1
        out[h] = h[:n]
    return out


def match_code_version(wanted: str, hashes) -> list:
    """The hashes of *hashes* that *wanted* names: every one it is the start
    of. A label, a longer prefix and the full hash all name one version; the
    caller decides what none or several mean. ``v2`` names nothing: numbered
    versions are gone, with no fallback (user, 2026-12-17)."""
    text = str(wanted).strip().lower()
    if not text:
        return []
    return sorted({h for h in hashes if h and h.lower().startswith(text)})


def function_versions(duck, fn_names) -> dict:
    """``{fn_name: [{"version": "3f9c2ab", "function_hash": …, "first_saved": …}]}``
    — every recorded version of each named function, **oldest first**. The
    list order is THE order of code versions; ``version`` is the label
    (:func:`code_version_labels`) and says nothing about order.

    The unfiltered counterpart to :func:`code_version_ordinals`, which drops
    single-version functions because *as a plot axis* they are not interesting.
    A version **picker** needs the opposite: a function that has run once still
    offers a choice ("latest", or that one version by name), and a dropdown that
    silently omitted it would present the user with an empty list for the most
    common case in any project.

    Labels are identical to ``code_version_ordinals``' — that function is
    expressed in terms of this one, so two readers cannot name one version
    two ways.

    ``first_saved`` is the earliest save timestamp of any record the version
    produced — what a picker shows beside the label, because a hash alone
    does not say which version is the older one.
    """
    names = [n for n in dict.fromkeys(fn_names) if n and n != SAVE_FUNCTION_NAME]
    if not names:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT inv.function_name, inv.function_hash, MIN(rs.timestamp) "
        "FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record_save rs ON rs.record_id = io.output_record_id "
        "WHERE inv.function_name IN ({ph}) AND inv.function_hash <> '' "
        "GROUP BY inv.function_name, inv.function_hash",
        names,
    )
    by_name: dict = {}
    for fn_name, fn_hash, first_saved in rows:
        by_name.setdefault(fn_name, []).append((first_saved or "", fn_hash))

    out: dict = {}
    for fn_name, versions in by_name.items():
        # (timestamp, hash) sort: hash breaks ties deterministically when two
        # versions share a timestamp, so ordinals never shuffle between reads.
        labels = code_version_labels(fn_hash for _saved, fn_hash in versions)
        out[fn_name] = [
            {
                "version": labels[fn_hash],
                "function_hash": fn_hash,
                "first_saved": first_saved or None,
            }
            for first_saved, fn_hash in sorted(versions)
        ]
    logger.debug(
        "function_versions: %d function(s) resolved: %s",
        len(out),
        {name: len(v) for name, v in sorted(out.items())},
    )
    return out


def last_run_versions(duck, fn_names=None) -> dict:
    """``{fn_name: {"function_hash", "last_saved", "hashes"}}`` — the version
    of each function that most recently SAVED a record, and every version it
    has recorded (``hashes``, any order).

    "Most recently saved", not "first saved" (:func:`function_versions`
    numbers by that): this answers "which code is my newest data made by",
    which is the version a checkout on another machine has to hold for that
    data to read current. A record with no ``_record_save`` row (superseded
    history that was trimmed) falls back to its ``created_at``.

    *fn_names* None means every function with a recorded invocation.
    """
    rows = duck.fetchall(
        "SELECT inv.function_name, inv.function_hash, "
        "MAX(COALESCE(CAST(rs.timestamp AS VARCHAR), CAST(r.created_at AS VARCHAR))) "
        "FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "LEFT JOIN _record_save rs ON rs.record_id = r.record_id "
        "WHERE inv.function_hash <> '' AND inv.function_name <> ? "
        "GROUP BY inv.function_name, inv.function_hash",
        [SAVE_FUNCTION_NAME],
    )
    wanted = None if fn_names is None else set(fn_names)
    by_name: dict = {}
    for fn_name, fn_hash, last_saved in rows:
        if wanted is not None and fn_name not in wanted:
            continue
        by_name.setdefault(fn_name, []).append((last_saved or "", fn_hash))
    out = {}
    for fn_name, versions in by_name.items():
        last_saved, fn_hash = max(versions)
        out[fn_name] = {
            "function_hash": fn_hash,
            "last_saved": last_saved or None,
            "hashes": [h for _t, h in versions],
        }
    logger.debug(
        "last_run_versions: %s",
        {n: (v["function_hash"][:12], len(v["hashes"])) for n, v in sorted(out.items())},
    )
    return out


def code_version_ordinals(duck, fn_names) -> dict:
    """``{fn_name: {fn_hash: label}}`` for functions holding **more than one**
    version, **oldest first** (dict order is each version's earliest save).
    The name is historical: the values were ``v1``/``v2``; they are the hash
    labels of :func:`code_version_labels` now, and the order is the dict's.

    **Scoped per function, deliberately** — unlike ``fn_version`` in
    :func:`variant_identity_batch`, which is numbered per *variable type*. Once
    versions accumulate along a chain, one column exists per upstream function
    and its levels must mean the same thing wherever that function appears; a
    per-type label would let one hash read two ways in two variables' columns.

    Functions with a single version are **omitted entirely**, so a caller can
    treat presence in this map as "this function is a real axis". That keeps the
    ordinary single-version project free of columns with a single level.

    Ordering is by earliest save; ``fn_hash`` breaks ties deterministically
    when two versions share a timestamp.
    """
    out: dict = {}
    for fn_name, versions in function_versions(duck, fn_names).items():
        if len(versions) < 2:
            continue  # single-version functions are not an axis
        out[fn_name] = {v["function_hash"]: v["version"] for v in versions}

    if out:
        logger.info(
            "code_version_ordinals: %d function(s) hold >1 version — records "
            "differing only by upstream code are distinguishable through them: %s",
            len(out),
            "; ".join(
                f"{name} [{len(versions)}]" for name, versions in sorted(out.items())
            ),
        )
    return out


def type_and_schema_id_batch(duck, record_ids) -> dict:
    """``{record_id: (type, schema_id)}``, current or not."""
    return {
        rid: (rtype, sid)
        for rid, rtype, sid in _chunked_in(
            duck,
            "SELECT record_id, type, schema_id FROM _record WHERE record_id IN ({ph})",
            list(record_ids),
        )
    }


def saved_at_batch(duck, record_ids) -> dict:
    """``{record_id: latest_save_timestamp}`` from ``_record_save``.

    ``_record_save`` is the only per-save recency source: ``_record`` is written
    ``ON CONFLICT DO NOTHING``, so its ``created_at`` freezes at first save. A
    record can have several save events; the newest is its recency. Records with
    no save row are absent from the map.
    """
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    # Asked per step and per changed input (109 times for 8 steps,
    # 2026-12-26): inside a current_record_snapshot each record is read once.
    known = _shared_read(duck, "saved_at", None, dict) if _SNAPSHOT.get() is not None else {}
    new = [rid for rid in ids if rid not in known]
    if new:
        known.update(dict.fromkeys(new))
        known.update(_chunked_in(
            duck,
            "SELECT record_id, MAX(timestamp) FROM _record_save "
            "WHERE record_id IN ({ph}) GROUP BY record_id",
            new,
        ))
    return {rid: known[rid] for rid in ids if known[rid] is not None}


def producing_function_versions_batch(duck, record_ids) -> dict:
    """``{record_id: {"fn_name", "fn_hash", "saved_at"}}`` for records produced by
    a **real** function call.

    Absent from the map (i.e. "has no function version") are:

    - raw/manual records — no producing invocation at all;
    - records whose producing invocation is the synthetic ``__save__`` anchor for
      direct-save kwargs (``function_hash`` is ``""`` there — see
      ``provenance.SAVE_FUNCTION_NAME``, which every function-enumerating query
      is required to exclude).

    Both read as "(raw)" downstream, which is what they are.
    """
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    inv_map = producing_invocation_batch(duck, ids)
    saved = saved_at_batch(duck, ids)
    out: dict = {}
    for rid in ids:
        inv = inv_map.get(rid)
        if inv is None:
            continue
        _inv_id, fn_name, fn_hash = inv
        if fn_name == SAVE_FUNCTION_NAME or not fn_hash:
            continue
        out[rid] = {
            "fn_name": fn_name,
            "fn_hash": fn_hash,
            "saved_at": saved.get(rid),
        }
    return out


def _chain_signature(chain: dict, run_chain: dict | None = None) -> str:
    """A deterministic scalar standing for a whole ``{fn_name: fn_hash}`` chain,
    optionally with each hop's run-options label folded in.

    Lets :func:`_order_versions` treat "this record's entire upstream code
    story" exactly as it already treats a single producing hash — grouping and
    recency logic stay in one place instead of gaining a chain-shaped twin.
    Never stored or shown; two chains are equal iff their signatures are.

    With ``run_chain`` the same hash under ``distribute=true`` and under
    ``distribute=false`` are two signatures — the whole reason the run options
    are in here (see ``is_latest`` in :func:`variant_identity_batch`).
    """
    run_chain = run_chain or {}
    return "|".join(
        f"{name}={chain[name]}"
        + (f"@{run_chain[name]}" if run_chain.get(name) is not None else "")
        for name in sorted(chain)
    )


def _order_versions(records, versions) -> tuple[dict, list, str | None]:
    """Group ``records`` by producing ``function_hash`` and order the versions →
    ``(by_hash, ordered_hashes, latest_hash)``.

    Called at two different scopes on purpose: over a whole variable type (to
    number the ordinals coherently) and over one schema location (to resolve
    which version is latest *there*). See :func:`variant_identity_batch`.

    Ordinals order by each version's **earliest** save so they stay stable as new
    versions appear (a third version appends ``v3`` rather than renumbering the
    first two under the user). The **latest** version is instead the one holding
    the most recently saved record — normally the same as last-by-ordinal, but
    deliberately not when an older version is re-run on purpose: whatever was
    written most recently is what "latest" should mean.

    ``fn_hash`` breaks ties deterministically when two saves share a timestamp
    (``_record_save.timestamp`` is a string with finite resolution, and a batch
    save writes many rows within it).
    """
    by_hash: dict = {}
    for rid in records:
        info = versions.get(rid)
        if info is not None:
            by_hash.setdefault(info["fn_hash"], []).append(rid)
    if not by_hash:
        return {}, [], None

    def _saved_at(rid: str) -> str:
        return (versions.get(rid) or {}).get("saved_at") or ""

    latest_hash = max(
        by_hash, key=lambda h: (max(_saved_at(r) for r in by_hash[h]), h)
    )
    ordered = sorted(by_hash, key=lambda h: (min(_saved_at(r) for r in by_hash[h]), h))
    return by_hash, ordered, latest_hash


def _downstream_of_stale(duck, closure, is_latest_of: dict) -> list:
    """The still-latest records of *is_latest_of* made of a record
    ``scidb_run_option_stale`` calls stale, itself included. Each ancestor is
    judged at its own location, so a subject-level summary of 6MWT trials is
    not stale because STS ran since."""
    rec_to_inv, _constants, inv_var_inputs, *_rest = closure
    if not rec_to_inv:
        return []
    stale = {
        rid
        for (rid,) in duck.fetchall(
            f"SELECT record_id FROM {RUN_OPTION_STALE_MACRO}(record_ids := ?::VARCHAR[]) WHERE stale",
            [list(rec_to_inv)],
        )
    }
    if not stale:
        return []
    out = []
    for seed, latest in is_latest_of.items():
        if not latest:
            continue
        todo, seen = [seed], set()
        while todo:
            rid = todo.pop()
            if rid in seen:
                continue
            seen.add(rid)
            if rid in stale:
                out.append(seed)
                break
            inv = rec_to_inv.get(rid)
            if inv is not None:
                todo.extend(inv_var_inputs.get(inv[0], ()))
    return out


def _supersede_same_invocation(duck, peers: dict, is_latest_of: dict, saved: dict) -> int:
    """Among the still-latest records at one location that ONE invocation
    produced, keep only the most recently saved; mark the rest not-latest in
    place. Returns how many were superseded.

    One invocation is one call — same code, options, inputs and constants. It
    writing different content to the same location twice means something the
    identity does not see changed in between, and the newer answer is the
    current one:

    * the iteration level: a placeholder-free CSV read per subject saved the
      whole table at every subject; the one-call re-run saved one row there
      (scistack.log run n1irqety, 2026-09-29);
    * the file behind a PathInput was edited — its identity is the NAME only
      (`to_key`), never the file's content;
    * a nondeterministic function, re-run.

    The chain rule above cannot tell these apart: both records share one
    code + run-option signature, so both were latest and overplotted.

    Records saved at the SAME timestamp stay latest together: that is one save
    batch, not a later answer, and nothing here may split a run's own output.
    Per LOCATION like the chain rule, so a location the newer run never wrote
    (a subject since deleted from the CSV) keeps its record — hide it.
    """
    # Only locations holding 2+ latest records can have anything to supersede;
    # the ordinary one-record location costs nothing.
    crowded = {
        loc: [rid for rid in bucket if is_latest_of.get(rid)]
        for loc, bucket in peers.items()
    }
    crowded = {loc: rids for loc, rids in crowded.items() if len(rids) > 1}
    if not crowded:
        return 0
    producer = producing_invocation_batch(
        duck, [rid for rids in crowded.values() for rid in rids]
    )
    superseded: list = []  # (location, invocation_id, kept, dropped)
    tied: list = []  # (location, invocation_id, n records sharing the newest save)
    for loc, rids in crowded.items():
        by_inv: dict = {}
        for rid in rids:
            if rid in producer:
                by_inv.setdefault(producer[rid][0], []).append(rid)
        for inv_id, group in by_inv.items():
            if len(group) < 2:
                continue
            newest = max(saved.get(rid) or "" for rid in group)
            kept = [rid for rid in group if (saved.get(rid) or "") == newest]
            dropped = [rid for rid in group if (saved.get(rid) or "") < newest]
            if len(kept) > 1:
                tied.append((loc, inv_id, len(kept)))
            for rid in dropped:
                is_latest_of[rid] = False
            if dropped:
                superseded.append((loc, inv_id, kept, dropped))
    if superseded:
        n = sum(len(d) for *_x, d in superseded)
        (vtype, sid), inv_id, kept, dropped = superseded[0]
        logger.info(
            "variant_identity: %d record(s) at %d location(s) superseded by a "
            "newer save of the SAME invocation (same code, options, inputs — "
            "e.g. a re-run at another level, or an edited input file) — marked "
            "not-latest. e.g. %s schema_id=%s invocation %s: kept %s, dropped %s",
            n,
            len(superseded),
            vtype,
            sid,
            inv_id[:12],
            [r[:12] for r in kept],
            [r[:12] for r in dropped],
        )
    if tied:
        (vtype, sid), inv_id, count = tied[0]
        logger.info(
            "variant_identity: %d location(s) hold several records of one "
            "invocation saved at the same instant — kept all as latest (one "
            "save batch). e.g. %s schema_id=%s invocation %s: %d record(s)",
            len(tied),
            vtype,
            sid,
            inv_id[:12],
            count,
        )
    return sum(len(d) for *_x, d in superseded)


def variant_identity_batch(duck, record_ids, max_depth: int = 20) -> dict:
    """What distinguishes each record from the others **at its own location** —
    ``{record_id: {branch_params, fn_name, fn_hash, fn_version, is_latest,
    saved_at}}``.

    This is the *display* discriminator, and it is deliberately NOT the same
    thing as the supersession keys used by ``load`` and node state
    (``variant_keys_batch`` / ``current_record_ids``, which ``load`` and node state share).
    Those answer "does this new record replace that old one?" — and a re-run
    after a function-body edit correctly answers *yes*, which is why downstream
    consumers see only the newest. This answers the different question the UI
    has to ask: "these records coexist on screen — what do I call each one?"
    Two records that the supersession key calls identical still need distinct
    names, or the UI shows the same label twice and a plot overplots two
    function versions as if they were replicates. See
    ``docs/claude/function-version-variants.md``.

    Fields:

    ``branch_params``
        Exactly :func:`branch_params_batch` — upstream constants. Unchanged.
    ``fn_name`` / ``fn_hash``
        The producing function and the hash of the source that produced it, or
        ``None`` for raw records (see
        :func:`producing_function_versions_batch`).
    ``fn_version``
        The label of the producing code (:func:`code_version_labels`, the
        start of its hash) among the versions of this record's **variable
        type**. **``None`` unless the type actually holds more than one
        version**, so the ordinary single-version case shows no version at
        all.
    ``is_latest``
        Whether this record's **whole upstream chain** — the code of every
        function in it AND the run options each ran under — is the most
        recently written one **at its own schema location**. A property of the
        chain, not the record: two records of the same chain (a plain re-save)
        are both latest, which is what pinning wants — pin a version, keep all
        of its rows. ``None`` for raw records.

        Chain-wide rather than one-hop since 2026-09-08. A record whose own
        producing function never changed is still stale when something upstream
        of it did; the one-hop test called both such records current and let
        them overplot (``docs/claude/variant-selection.md`` §2).

        Run-option-aware since 2026-09-14. ``distribute``/``as_table`` are
        folded into ``invocation_id``, so a re-run under different options is a
        different invocation writing a SECOND record to the same location — same
        code, same constants. Without the options in the signature both records
        were "latest" and a ``distribute=false`` loader run overplotted its
        ``distribute=true`` re-run trial for trial.

        Run options are judged **per function, globally**, on top of the
        per-location chain rule: a record whose chain used an option set that
        is not the one its function was most recently run under is NOT latest,
        even where it is the only record (:func:`current_run_options` says
        why the scope differs from code's).

        Same-invocation re-saves since 2026-09-29: of the records ONE
        invocation wrote to a location, only the newest save is latest
        (:func:`_supersede_same_invocation` — a re-run at another level, an
        edited input file). Same-instant saves stay latest together.
    ``code_chain``
        ``{fn_name: label}`` over the record's upstream functions, restricted to
        those holding more than one version (:func:`code_version_ordinals`).
        Empty for a project where nothing was ever edited, so this costs the
        ordinary case nothing. Ordinals here are scoped **per function**, unlike
        ``fn_version`` above — see that function's docstring for why the two
        scopes differ.
    ``run_chain``
        ``{fn_name: label}`` over the record's upstream functions, restricted to
        those that have been invoked under more than one run-option set
        (:func:`run_option_axes`) — the same presence-means-axis rule as
        ``code_chain``, so the ordinary project sees an empty dict. Labels are
        :func:`run_options_label` strings (``distribute=true``).
    ``saved_at``
        The record's newest ``_record_save`` timestamp.

    **The two scopes differ on purpose.** "Does this type hold more than one
    version" is asked per *type*, because Plot Studio turns the label into one
    factor column spanning every location at once. ``is_latest`` is resolved per *location* because pinning "the
    latest" must keep each location's own newest version, or a subject never
    re-run under the newest code silently disappears from the figure.

    Both are computed over **every** non-excluded record of the relevant type
    that still has data (a save event; a deleted or cleared version is not
    numbered),
    not just over ``record_ids``, so a caller asking about a subset gets the same
    labels as one asking about everything.
    """
    seeds = list(dict.fromkeys(record_ids))
    if not seeds:
        return {}

    # --- locations of the requested records ---
    loc_rows = _chunked_in(
        duck,
        "SELECT record_id, type, schema_id FROM _record WHERE record_id IN ({ph})",
        seeds,
    )
    loc_of: dict = {rid: (vtype, sid) for rid, vtype, sid in loc_rows}
    locations = set(loc_of.values())

    # --- every non-excluded record sharing those locations ---
    # Queried by type (few) then filtered to the requested locations in Python;
    # a pairwise (type, schema_id) IN-list is awkward to chunk and buys nothing,
    # since the display callers already load a whole type's records anyway.
    types = sorted({vtype for vtype, _sid in locations})
    peer_rows = _chunked_in(
        duck,
        "SELECT record_id, type, schema_id FROM _record "
        "WHERE type IN ({ph}) AND " + not_excluded_sql("_record"),
        types,
    )
    peers: dict = {}  # requested location -> [record_id, ...]
    by_type: dict = {}  # type -> [record_id, ...] (every location of that type)
    for rid, vtype, sid in peer_rows:
        by_type.setdefault(vtype, []).append(rid)
        loc = (vtype, sid)
        if loc in locations:
            peers.setdefault(loc, []).append(rid)
    # A requested record that is itself excluded won't come back above; keep it
    # so the caller always gets an entry for what it asked about.
    for rid, loc in loc_of.items():
        bucket = peers.setdefault(loc, [])
        if rid not in bucket:
            bucket.append(rid)

    all_rids = list(
        dict.fromkeys(
            [rid for bucket in by_type.values() for rid in bucket]
            + [rid for bucket in peers.values() for rid in bucket]
        )
    )
    versions = producing_function_versions_batch(duck, all_rids)

    # --- version labels: one set per TYPE ---
    # Deliberately type-wide rather than per schema location: Plot Studio turns
    # the label into a factor column spanning every location in one frame, so
    # "more than one version" has to be one answer for the type. Computed over every non-excluded record of the
    # type — not just the requested ones — so a subset request labels the same
    # way a full one does.
    #
    # Over the records that still HAVE DATA (a save event), like every other
    # version label (`function_versions` joins `_record_save`; a stored pin
    # names code by hash, variant_pins). A version whose records were all
    # deleted or cleared is history: it was counted and made the type read as
    # holding two versions after a clear and one re-run (2026-12-17,
    # docs/claude/live-vs-history.md).
    saved = saved_at_batch(duck, all_rids)
    fn_version_of: dict = {}  # record_id -> hash label
    ambiguous: list = []  # types holding more than one function version
    history_versions: dict = {}  # type -> [fn_hash, ...] with no data left
    for vtype, bucket in by_type.items():
        with_data = [rid for rid in bucket if rid in saved]
        by_hash, ordered, _latest = _order_versions(with_data, versions)
        if len(with_data) != len(bucket):
            all_hashes = _order_versions(bucket, versions)[1]
            gone = [h for h in all_hashes if h not in by_hash]
            if gone:
                history_versions[vtype] = gone
        if len(ordered) < 2:
            continue
        ambiguous.append((vtype, ordered))
        labels = code_version_labels(ordered)
        for fn_hash in ordered:
            for rid in by_hash[fn_hash]:
                fn_version_of[rid] = labels[fn_hash]

    # --- code chains: the whole upstream version story, not just one hop ---
    # Scoped to the requested LOCATIONS, not to `all_rids`. The type-wide set
    # exists to number `fn_version` coherently, which needs only the cheap
    # one-hop `versions` map; a chain walk over every record of every type would
    # multiply the cost of opening a panel for no gain, since `code_chain` is
    # reported for seeds and `is_latest` compares within a location.
    chain_rids = list(
        dict.fromkeys([rid for bucket in peers.values() for rid in bucket])
    )
    closure = _build_upstream_closure(duck, chain_rids, max_depth)
    full_chains = chain_batch(duck, chain_rids, max_depth, closure=closure)
    chains = {rid: c["code"] for rid, c in full_chains.items()}
    run_chains = {rid: c["run"] for rid, c in full_chains.items()}
    chain_fn_names = {name for chain in chains.values() for name in chain}
    ordinals = code_version_ordinals(duck, chain_fn_names)
    run_axes = run_option_axes(duck, chain_fn_names)

    # --- is_latest: resolved per LOCATION, over the WHOLE chain ---
    # Deliberately NOT type-wide, unlike the ordinals above. Pinning "the
    # latest" has to keep each location's own newest version, or a subject that
    # was never re-run under the newest code silently vanishes from the figure.
    #
    # Keyed on the whole chain rather than the producing hash alone: a record
    # whose own function never changed is still stale if something upstream of
    # it did, and the one-hop version of this check called both records current
    # and let them overplot. Reuses `_order_versions` by handing it a synthetic
    # per-record "hash" that stands for the entire chain, so latest-ness keeps
    # meaning "newest thing here" and nothing about the ordering rules changes.
    #
    # Each hop's run options ride along in the signature (`_chain_signature`),
    # so a re-run of unchanged code under different distribute/as_table is a
    # different chain here and the older one stops being "latest" — which is
    # what makes the plot default drop it and `code_version="latest"` loads skip
    # it. Two records of identical code AND options remain both-latest here —
    # unless one invocation wrote both, which `_supersede_same_invocation`
    # settles below.
    chain_versions = {
        rid: {
            "fn_hash": _chain_signature(chain, run_chains.get(rid)),
            "saved_at": saved.get(rid),
        }
        for rid, chain in chains.items()
        if chain
    }
    is_latest_of: dict = {}  # record_id -> bool
    for bucket in peers.values():
        by_hash, _ordered, latest_hash = _order_versions(bucket, chain_versions)
        for chain_sig, rids in by_hash.items():
            for rid in rids:
                is_latest_of[rid] = chain_sig == latest_hash

    # --- run options: current per FUNCTION and key scope ---
    # The per-location rule above cannot see a location the newer run never
    # produced (a trial that only ever existed under the old option set), and
    # there the stale record is the newest thing present. So a second test: a
    # record on whose chain any record is run-option stale AT ITS OWN LOCATION
    # is not-latest (scidb_run_option_stale, the one rule).
    stale_by_run = 0
    if run_axes:
        for rid in _downstream_of_stale(duck, closure, is_latest_of):
            is_latest_of[rid] = False
            stale_by_run += 1
        if stale_by_run:
            logger.info(
                "variant_identity: %d record(s) are the newest at their location "
                "but were built under a superseded run-option set — marked "
                "not-latest (newest options per scope: %s)",
                stale_by_run,
                current_run_options(duck, run_axes),
            )

    # --- same call, newer answer: the newest save of one INVOCATION wins ---
    _supersede_same_invocation(duck, peers, is_latest_of, saved)

    # One summary line per call, not one per type: this runs on every
    # variable-panel open. The detail that matters is which types became
    # ambiguous and what produced them, so a sample is spelled out.
    if ambiguous:
        sample = "; ".join(
            "{} [{}]".format(
                vtype,
                " ".join(h[:12] for h in ordered) + " (oldest first)",
            )
            for vtype, ordered in ambiguous[:3]
        )
        logger.info(
            "variant_identity: %d type(s) hold >1 function version — their "
            "records are distinguishable only by the code that produced them: "
            "%s%s",
            len(ambiguous),
            sample,
            f" (+{len(ambiguous) - 3} more)" if len(ambiguous) > 3 else "",
        )

    if history_versions:
        logger.debug(
            "variant_identity: %d type(s) have function version(s) with no data "
            "left (deleted or cleared), not numbered: %s",
            len(history_versions),
            {t: [h[:12] for h in hs] for t, hs in sorted(history_versions.items())},
        )

    # --- assemble, for the requested records only ---
    # saved_at comes from its own lookup, not from `versions`: a raw record has
    # no function version but still has a save time, and the UI sorts on it.
    # `all_rids` is a superset of `seeds`, so one lookup serves both.
    bp_map = branch_params_batch(duck, seeds, max_depth)
    out: dict = {}
    for rid in seeds:
        info = versions.get(rid) or {}
        chain = chains.get(rid, {})
        out[rid] = {
            "branch_params": bp_map.get(rid, {}),
            "fn_name": info.get("fn_name"),
            "fn_hash": info.get("fn_hash"),
            "fn_version": fn_version_of.get(rid),
            "is_latest": is_latest_of.get(rid),
            "saved_at": saved.get(rid),
            # Only multi-version functions appear — `code_version_ordinals`
            # omits the rest — so this is empty for the ordinary project and
            # a caller can treat a key's presence as "this is a real axis".
            "code_chain": {
                fn_name: ordinals[fn_name][fn_hash]
                for fn_name, fn_hash in chain.items()
                if fn_name in ordinals and fn_hash in ordinals[fn_name]
            },
            # Same presence rule as code_chain: only functions that actually
            # ran more than one way appear, so a key here IS a real axis.
            "run_chain": {
                fn_name: label
                for fn_name, label in run_chains.get(rid, {}).items()
                if fn_name in run_axes and label is not None
            },
        }
    return out


def glue_source(duck, virtual_record_id: str) -> dict | None:
    """Resolve a virtual glue record to what it reshapes.

    Returns ``{record_id, variable_type, chain_names, chain_hash, whole_table}``
    — the real
    upstream record, its type, the glue node names in application order and the
    chain's content hash — or ``None`` if ``virtual_record_id`` is not a glue
    record (or its producing invocation is missing).

    This is the one place the extra hop is *undone*. Read paths that care about
    which variable *type* feeds a parameter (config variants, pipeline
    structure, expected-invocation prediction) go through here, so glue never
    leaks into them as a pseudo variable type named ``__glue__``.
    """
    rows = duck.fetchall(
        "SELECT ii.input_record_id, inv.function_name, inv.function_hash, r.type, "
        "inv.glue_whole_table "
        "FROM _invocation_output io "
        "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
        "JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id "
        "LEFT JOIN _record r ON r.record_id = ii.input_record_id "
        "WHERE io.output_record_id = ? AND ii.param_name = ? "
        "ORDER BY ii.input_record_id LIMIT 1",
        [virtual_record_id, GLUE_INPUT_PARAM],
    )
    if not rows:
        return None
    src_rid, fn_name, fn_hash, src_type, whole = rows[0]
    return {
        "record_id": src_rid,
        "variable_type": src_type,
        "chain_names": (fn_name or "").split(GLUE_NAME_SEPARATOR),
        "chain_hash": fn_hash or "",
        "whole_table": bool(whole),
    }


def glue_invocation_ids(duck) -> set:
    """Every invocation that produced a virtual glue record.

    A glue hop is **not a pipeline step** (D5): it has no run button, no node
    state and no place in the compiled pipeline. Queries that enumerate
    pipeline steps or function variants must skip these, the same way they
    already skip synthetic ``__save__`` invocations. Identified by their output
    record's type rather than by ``function_name``, which is the user's glue
    name and could collide with a real function.
    """
    return {
        row[0]
        for row in duck.fetchall(
            "SELECT DISTINCT io.invocation_id FROM _invocation_output io "
            "JOIN _record r ON r.record_id = io.output_record_id "
            f"WHERE r.type IN {_types_sql(GLUE_RECORD_TYPES)}",
            list(GLUE_RECORD_TYPES),
        )
    }


def invocation_inputs(duck, invocation_id: str):
    """Split an invocation's input edges into variable inputs and constants.

    Returns ``(var_inputs, constants)`` where ``var_inputs`` is a list of
    ``{record_id, param_name, variable_type}`` (sorted by param) and
    ``constants`` is ``{param_name: typed_value}``.

    A param fed through a glue chain has a **virtual glue record** on its edge
    (see ``docs/claude/free-code-glue-nodes.md`` §2). ``record_id`` stays the
    virtual rid — that is the real edge, and the one traversals must follow —
    but ``variable_type`` reports the *source* variable's type, plus
    ``glue_chain`` / ``glue_source_record_id``. Callers that ask "which type
    feeds this param?" therefore keep working unchanged, and callers that care
    about the glue can see it.
    """
    edges = invocation_edges_batch(duck, [invocation_id]).get(invocation_id)
    if edges is None:
        return [], {}
    return edges["var_inputs"], edges["constants"]


def invocation_path_inputs(duck, invocation_id: str) -> dict[str, str]:
    """``{param_name: spec_json_str}`` for an invocation's PathInput inputs.

    The spec string is ``PathInput.to_key()`` (JSON: template, root_folder, …),
    stored as a distinctly-typed (:data:`PATHINPUT_TYPE`) input record.
    """
    edges = invocation_edges_batch(duck, [invocation_id]).get(invocation_id)
    return dict(edges["path_inputs"]) if edges else {}


def invocation_edges_batch(duck, invocation_ids) -> dict:
    """Every input edge of many invocations, read in one pass.

    THE one reader of ``_invocation_input`` rows as a call's wiring;
    :func:`invocation_inputs` and :func:`invocation_path_inputs` are this
    function for one id. Returns ``{invocation_id: {...}}`` with:

    * ``var_inputs`` — ``[{record_id, param_name, variable_type}]`` sorted by
      ``(param, record_id)``; a glued param reports its SOURCE type plus
      ``glue_chain`` / ``glue_chain_hash`` / ``glue_source_record_id``;
    * ``constants`` — ``{param: typed value}``;
    * ``path_inputs`` — ``{param: PathInput.to_key() JSON}``;
    * ``selectors`` — ``{param: raw selector JSON}`` (edges that carry one);
    * ``declared_names`` — ``{param: declared Parameter name}`` (recorded ones).
    * ``constant_glue`` — ``{param: {glue_chain, glue_chain_hash,
      glue_record_id, constant_record_id}}`` for each Parameter-fed glued
      constant. Such a param is in ``constants`` with its RAW value (and in
      ``declared_names`` under the Parameter's name), never in
      ``var_inputs``; ``glue_record_id`` is the virtual record its edge
      actually binds, for traversals.
    * ``pathinput_glue`` — ``{param: {glue_chain, glue_chain_hash,
      glue_record_id, pathinput_record_id}}`` for each PathInput-fed glue.
      Such a param is in ``path_inputs`` with the PathInput's spec (and in
      ``declared_names`` under its declared name), exactly as an unglued
      PathInput is; the glue rides beside it.

    An invocation with no input edges is absent from the result.

    Batched because the canvas asks this of EVERY invocation twice per build
    (``pipeline_variants`` and each call site's ``function_variant_configs``):
    per invocation it was 3-4 queries, ~3,400 round trips and ~4 s of an 11 s
    ``get_pipeline`` on 843 invocations (cleanup-audit F15/F16). Glue sources
    are resolved in one :func:`glue_source_batch` call, not one query each.
    """
    ids = [i for i in dict.fromkeys(invocation_ids) if i]
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT ii.invocation_id, ii.param_name, ii.input_record_id, r.type, "
        "c.value_repr, ii.selector, ii.declared_name "
        "FROM _invocation_input_current ii "
        "LEFT JOIN _record r ON r.record_id = ii.input_record_id "
        "LEFT JOIN _constant_current c ON c.record_id = ii.input_record_id "
        "WHERE ii.invocation_id IN ({ph})",
        ids,
    )
    glue_src = glue_source_batch(
        duck,
        [in_rid for _i, _p, in_rid, rtype, *_ in rows if rtype in GLUE_RECORD_TYPES],
    )
    out: dict = {}
    for inv_id, param_name, in_rid, rtype, value_repr, selector, declared in rows:
        edges = out.get(inv_id)
        if edges is None:
            edges = out[inv_id] = {
                "var_inputs": [],
                "constants": {},
                "path_inputs": {},
                "selectors": {},
                "declared_names": {},
                "constant_glue": {},
                "pathinput_glue": {},
                # {param: Merge.to_key()} for Merge-fed arguments (the
                # __merge__ record); their constituents stay in var_inputs.
                "merges": {},
                # The axis JSON of a call that narrowed below its level, or None.
                "selection": None,
                # {param: value} of display-only constants (scidb.model.display).
                "display": {},
            }
        # A display-only constant (scidb.model.display): its own bucket, never
        # an identity constant nor a selector the call site compares.
        if rtype == CONSTANT_TYPE and is_display_selector(selector):
            edges["display"][param_name] = _safe_literal(value_repr)
            if declared is not None:
                edges["declared_names"][param_name] = declared
            continue
        if selector is not None:
            edges["selectors"][param_name] = selector
        if declared is not None:
            edges["declared_names"][param_name] = declared
        if rtype == PATHINPUT_TYPE:
            # A spec, not a variable nor a sweep constant. A spec record
            # without its _constant row carries no template, so it is skipped
            # (the per-invocation reader inner-joined _constant).
            if value_repr is not None:
                edges["path_inputs"][param_name] = value_repr
        elif rtype == SELECTION_TYPE:
            edges["selection"] = value_repr
        elif rtype == MERGE_TYPE:
            if value_repr is not None:
                edges["merges"][param_name] = value_repr
        elif rtype == CONSTANT_TYPE:
            edges["constants"][param_name] = _safe_literal(value_repr)
        elif rtype == CONSTANT_GLUE_TYPE:
            # A Parameter-fed glue (docs/claude/free-code-glue-nodes.md §1):
            # the param is a CONSTANT with its raw value and the Parameter's
            # declared name (both on the hop's input edge), the glue beside it.
            src = glue_src.get(in_rid) or {}
            edges["constants"][param_name] = src.get("constant_value")
            if src.get("declared_name"):
                edges["declared_names"][param_name] = src["declared_name"]
            edges["constant_glue"][param_name] = {
                "glue_chain": src.get("chain_names") or [],
                "glue_chain_hash": src.get("chain_hash") or "",
                "glue_record_id": in_rid,
                "constant_record_id": src.get("record_id"),
                "glue_extras": src.get("extras") or {},
            }
        elif rtype == PATHINPUT_GLUE_TYPE:
            # A PathInput-fed glue (docs/claude/free-code-glue-nodes.md §1):
            # the param is a PATHINPUT with its spec and declared name (both on
            # the hop's input edge), the glue beside it.
            src = glue_src.get(in_rid) or {}
            if src.get("path_input_spec") is not None:
                edges["path_inputs"][param_name] = src["path_input_spec"]
            if src.get("declared_name"):
                edges["declared_names"][param_name] = src["declared_name"]
            edges["pathinput_glue"][param_name] = {
                "glue_chain": src.get("chain_names") or [],
                "glue_chain_hash": src.get("chain_hash") or "",
                "glue_record_id": in_rid,
                "pathinput_record_id": src.get("record_id"),
                "glue_extras": src.get("extras") or {},
            }
        elif rtype == GLUE_TYPE:
            src = glue_src.get(in_rid) or {}
            edges["var_inputs"].append(
                {
                    "record_id": in_rid,
                    "param_name": param_name,
                    "variable_type": src.get("variable_type") or GLUE_TYPE,
                    "glue_chain": src.get("chain_names") or [],
                    "glue_chain_hash": src.get("chain_hash") or "",
                    "glue_whole_table": bool(src.get("whole_table")),
                    "glue_source_record_id": src.get("record_id"),
                    "glue_extras": src.get("extras") or {},
                }
            )
        else:
            edges["var_inputs"].append(
                {
                    "record_id": in_rid,
                    "param_name": param_name,
                    "variable_type": rtype,
                }
            )
    for edges in out.values():
        edges["var_inputs"].sort(key=lambda d: (d["param_name"], d["record_id"]))
    return out


def invocation_outputs_batch(duck, invocation_ids) -> dict:
    """``{invocation_id: [(output_num, output_record_id, output_type), ...]}``
    for many invocations in one pass (the per-invocation query was ~1 s of
    ``pipeline_variants`` on 843 invocations)."""
    ids = [i for i in dict.fromkeys(invocation_ids) if i]
    if not ids:
        return {}
    out: dict = {}
    for inv_id, output_num, out_rid, out_type in _chunked_in(
        duck,
        "SELECT io.invocation_id, io.output_num, io.output_record_id, rec.type "
        "FROM _invocation_output io "
        "JOIN _record rec ON rec.record_id = io.output_record_id "
        "WHERE io.invocation_id IN ({ph})",
        ids,
    ):
        out.setdefault(inv_id, []).append((output_num, out_rid, out_type))
    return out


def invocation_id_is_current(duck, invocation_id: str) -> bool:
    """Whether a stored invocation's id is what TODAY's recipe
    (``provenance.compute_invocation_id``) computes from that invocation's own
    stored facts -- its function name and hash, run options, level and input
    edges. ``False`` means it was recorded under an older recipe (before
    2026-10-23 the function name was not part of the id): its results are the
    same computation, but node state predicts ids with today's recipe and
    can never find it, so the skip gate must not call it current. A re-run
    then writes it once under the current id and the node goes green.

    ``True`` for an id that is not found (nothing to judge)."""
    from scidb.provenance.graph import compute_invocation_id

    row = duck.fetchone(
        "SELECT function_name, function_hash, as_table, distribute, across_variants, "
        "iteration_level FROM scidb_invocation() WHERE invocation_id = ?",
        [invocation_id],
    )
    if row is None:
        return True
    fn_name, fn_hash, as_table, distribute, across, level = row
    edges = duck.fetchall(
        "SELECT param_name, input_record_id, selector FROM _invocation_input "
        "WHERE invocation_id = ?",
        [invocation_id],
    )
    recomputed = compute_invocation_id(
        fn_hash,
        list(as_table or []),
        distribute,
        [(p, r, s) for p, r, s in edges],
        across_variants=list(across or []),
        iteration_level=None if level is None else list(level),
        function_name=fn_name,
        path_outputs=path_outputs_batch(duck, [invocation_id]).get(invocation_id),
    )
    if recomputed != invocation_id:
        logger.debug(
            "invocation %s of %s was recorded under an older id recipe (today's: %s)",
            invocation_id, fn_name, recomputed,
        )
    return recomputed == invocation_id


def stored_invocation_signature(duck, record_id: str):
    """Signature of the invocation that produced ``record_id``, for skip_computed.

    Returns ``None`` if the record has no producing invocation (raw/manual), else
    ``{"function_hash", "var_inputs", "const_hashes", "path_inputs",
    "run_options"}`` —
    ``run_options`` being :func:`run_options_label` of the invocation, so the
    gate can refuse a record produced under other options (pooled vs split,
    distributed vs not) that happens to share the edge set — where ``var_inputs`` maps
    ``param -> [(input_record_id, selector), ...]`` — a LIST, because an
    aggregating call consumes several records under one parameter and every
    one of them is an edge (since 2026-09-20 under the real parameter name;
    keeping one edge per param here is what made folding the names break
    skip_computed the first time) — and ``const_hashes`` maps
    ``param -> content_hash``, and ``path_inputs`` maps ``param -> PathInput
    spec record id`` (or its virtual ``__pathinput_glue__`` record id, behind
    glue), and ``constant_glue`` maps ``param -> virtual
    __constant_glue__ record id`` (a Parameter-fed glued constant — in
    neither ``var_inputs`` nor ``const_hashes``). This is the new-table replacement for the old
    ``_lineage`` reads (function hash + input edges + constant records).
    """
    inv = producing_invocation(duck, record_id)
    if inv is None:
        return None
    inv_id, _fn_name, fn_hash = inv
    opts = duck.fetchone(
        "SELECT distribute, as_table, for_columns, across_variants, iteration_level "
        "FROM scidb_invocation() WHERE invocation_id = ?",
        [inv_id],
    )
    rows = duck.fetchall(
        "SELECT ii.param_name, ii.input_record_id, ii.selector, r.type, c.content_hash, "
        "c.value_repr "
        "FROM _invocation_input ii "
        "LEFT JOIN _record r ON r.record_id = ii.input_record_id "
        "LEFT JOIN _constant_current c ON c.record_id = ii.input_record_id "
        "WHERE ii.invocation_id = ?",
        [inv_id],
    )
    var_inputs: dict[str, list] = {}
    const_hashes: dict[str, str] = {}
    path_inputs: dict[str, str] = {}
    constant_glue: dict[str, str] = {}
    display_hashes: dict[str, str] = {}
    merges: dict[str, str] = {}
    selection = None
    for param, in_rid, selector, rtype, chash, value_repr in rows:
        if rtype == CONSTANT_TYPE and is_display_selector(selector):
            # Display-only text (scidb.model.display): compared on its own, so
            # the gate still finds the figure and staleness says why.
            display_hashes[param] = chash
            continue
        if rtype == SELECTION_TYPE:
            selection = value_repr
            continue
        if rtype == MERGE_TYPE:
            # The Merge record (name, how, constituents): compared on its own,
            # never mixed into the variable rid sets.
            merges[param] = in_rid
            continue
        if rtype == CONSTANT_GLUE_TYPE:
            # A Parameter-fed glued constant: compared by its virtual record
            # (the value, glue body and glued value are all in that id).
            constant_glue[param] = in_rid
            continue
        if rtype in (PATHINPUT_TYPE, PATHINPUT_GLUE_TYPE):
            # PathInput spec record — identity since 2026-09-25, so staleness
            # compares it too (a different file is a different call). Behind
            # glue the edge binds the virtual glue record, which is what the
            # skip gate's target is (provenance.save.pathinput_edge_rid).
            path_inputs[param] = in_rid
            continue
        if rtype == CONSTANT_TYPE:
            const_hashes[param] = chash
        else:
            var_inputs.setdefault(param, []).append((in_rid, selector))
    return {
        "function_hash": fn_hash,
        "var_inputs": var_inputs,
        "const_hashes": const_hashes,
        "display_hashes": display_hashes,
        "path_outputs": path_outputs_batch(duck, [inv_id]).get(inv_id) or {},
        "path_inputs": path_inputs,
        "constant_glue": constant_glue,
        "selection": selection,
        "merges": merges,
        "run_options": run_options_label(*opts) if opts else run_options_label(False, None),
    }


def _fetch_record_node(duck, record_id: str, schema_keys: list[str], restore=None):
    """``{type, schema}`` for a variable record, or ``None`` if absent.

    Constants are not pipeline nodes, so callers filter them out by ``type``.
    ``restore(key, value)`` gives each schema value its key's type
    (``DatabaseManager.restore_schema_value``); callers holding a manager
    pass it, so a trace shows ``cycle=10`` spelled as the record was saved.
    """
    restore = restore or (lambda _key, value: from_schema_str(value))
    schema_cols = ", ".join(f's."{k}"' for k in schema_keys)
    select_extra = (", " + schema_cols) if schema_keys else ""
    rows = duck.fetchall(
        f"SELECT r.type{select_extra} "
        f"FROM _record r LEFT JOIN _schema s ON r.schema_id = s.schema_id "
        f"WHERE r.record_id = ?",
        [record_id],
    )
    if not rows:
        return None
    row = rows[0]
    schema = {}
    for i, key in enumerate(schema_keys):
        val = row[1 + i]
        if val is not None:
            schema[key] = restore(key, val)
    return {"type": row[0], "schema": schema}


# ---------------------------------------------------------------------------
# Derived branch_params (§6)
# ---------------------------------------------------------------------------
def derived_branch_params(duck, record_id: str, max_depth: int = 20) -> dict:
    """Accumulated constants up the ancestry, namespaced ``function.param``.

    The exact ``{fn.param: value}`` map the old system stored in the
    ``branch_params`` column, now derived from the graph instead of stored.
    """
    bp: dict = {}
    visited: set = set()
    stack = [(record_id, 0)]
    while stack:
        cur, depth = stack.pop()
        if cur in visited or depth > max_depth:
            continue
        visited.add(cur)
        inv = producing_invocation(duck, cur)
        if inv is None:
            continue
        inv_id, fn_name, _ = inv
        edges = invocation_edges_batch(duck, [inv_id]).get(inv_id) or {}
        for param, value in edges.get("constants", {}).items():
            bp[f"{fn_name}.{param}"] = value
        if edges.get("selection"):
            bp[f"{fn_name}.{_SELECTION_PARAM}"] = _selection_label(edges["selection"])
        for inp in edges.get("var_inputs", []):
            stack.append((inp["record_id"], depth + 1))
    return bp


# ---------------------------------------------------------------------------
# Upstream provenance — provably-correct edge walk (replaces the heuristic)
# ---------------------------------------------------------------------------
def upstream_provenance(db, record_id: str, max_depth: int = 20) -> list[dict]:
    """BFS over the bipartite graph from ``record_id`` toward its roots.

    Same node shape as the legacy heuristic implementation::

        {record_id, variable_type, schema, branch_params, function_name,
         constants, depth, inputs:[{record_id, param_name, variable_type}]}

    but every edge is a stored fact (no ``branch_params``-subset guessing).
    Returns ``[]`` for an unknown ``record_id``.
    """
    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    # Schema values are restored with each key's kind (numbers, dates or
    # strings), which the manager caches: one commit-revision check here, so a
    # kind another process changed is seen (plan D14), and none per node.
    db._check_schema_key_kinds()

    visited: set = set()
    result: list = []
    queue: list = [(record_id, 0)]

    while queue:
        rid, depth = queue.pop(0)
        if rid in visited or depth > max_depth:
            continue
        visited.add(rid)

        node = _fetch_record_node(duck, rid, schema_keys, restore=db.restore_schema_value)
        if node is None or node["type"] in NON_VARIABLE_INPUT_TYPES:
            continue

        inv = producing_invocation(duck, rid)
        if inv is not None:
            inv_id, fn_name, _fn_hash = inv
            var_inputs, constants = invocation_inputs(duck, inv_id)
        else:
            fn_name, var_inputs, constants = None, [], {}

        result.append(
            {
                "record_id": rid,
                "variable_type": node["type"],
                "schema": node["schema"],
                "branch_params": derived_branch_params(duck, rid, max_depth),
                "function_name": fn_name,
                "constants": constants,
                "depth": depth,
                "inputs": var_inputs,
            }
        )

        for inp in var_inputs:
            queue.append((inp["record_id"], depth + 1))

    return result


# ---------------------------------------------------------------------------
# Variant pin → records
# ---------------------------------------------------------------------------
def records_for_variant(
    db,
    variable,
    selection: dict | None = None,
    *,
    version_id: str | None = None,
    include_excluded: bool = False,
    **schema,
) -> list[str]:
    """The record_ids a **variant pin** names → ``[record_id, ...]``.

    ``selection`` is the vocabulary ``load()`` already honours — the dict a
    :class:`~scidb.model.variant.Variant` carries::

        {"__code__.grSides": "3f9c2ab",
         "__run__.loadGaitRiteOneFile": "distribute=true",
         "bandpass.low_hz": 20}

    Display spellings (``Code:grSides``, ``Run:loader``, ``CodeIsLatest``) are
    accepted too and canonicalized by
    :func:`~scidb.model.variant.normalize_selection`, so a selection held by the Plot
    Studio picker or typed at the CLI resolves to the same records as the
    ``Variant`` a scientist writes in ``for_each``.

    ``**schema`` are schema keys (``subject="S01"``); a non-schema kwarg is
    folded into the pin, exactly as ``BaseVariable.load`` folds it.

    This is the for_each input loader's own resolution and nothing beside it:
    one :meth:`~scidb.store.database.DatabaseManager._find_record` call with the
    same ``branch_params_filter`` and the same ``version_id`` rule
    (:func:`~scidb.model.variant.pin_loads_uncollapsed`: a code or run pin loads
    ``"all"``, because the latest-collapse merges code versions and run-option
    sets before any filter runs; anything else loads ``"latest"``). It exists
    so that "trace the variant I pinned" cannot answer about different records
    than feeding that variant to a function would — the rule that a list value
    means membership, that ``"latest"`` resolves per schema location, and that
    a bare name is suffix-matched all keep living in one place. Pass
    ``version_id`` only to override that rule deliberately.
    """
    from scidb.model.variant import normalize_selection, pin_loads_uncollapsed

    type_name = getattr(variable, "__name__", variable)
    nested = db._split_metadata(schema)
    pins = {
        **normalize_selection(nested.get("version") or {}),
        **normalize_selection(selection or {}),
    }
    if version_id is None:
        version_id = "all" if pin_loads_uncollapsed(pins) else "latest"
    df = db._find_record(
        type_name,
        nested_metadata={"schema": nested.get("schema", {}), "version": {}},
        version_id=version_id,
        branch_params_filter=pins or None,
        include_excluded=include_excluded,
    )
    rids = [] if df.empty else df["record_id"].tolist()
    logger.info(
        "records_for_variant(%s, schema=%s, pin=%s, version_id=%s): %d record(s)",
        type_name,
        nested.get("schema", {}) or "(any)",
        pins or "(none)",
        version_id,
        len(rids),
    )
    return rids


# ---------------------------------------------------------------------------
# Pipeline reconstruction (§8) — nodes + edges DAG for the queried record
# ---------------------------------------------------------------------------
def pipeline(db, record_id: str, max_depth: int = 20) -> dict:
    """Full upstream DAG for ``record_id`` as ``{"nodes": [...], "edges": [...]}``.

    ``nodes`` reuses :func:`upstream_provenance`'s node shape; ``edges`` are
    ``{from_record_id, to_record_id, param_name}`` (from upstream input → the
    record that consumed it). Provably correct — every edge is stored.
    """
    nodes = upstream_provenance(db, record_id, max_depth)
    edges = []
    for node in nodes:
        for inp in node["inputs"]:
            edges.append(
                {
                    "from_record_id": inp["record_id"],
                    "to_record_id": node["record_id"],
                    "param_name": inp["param_name"],
                }
            )
    return {"nodes": nodes, "edges": edges}


# ---------------------------------------------------------------------------
# Execution audit (§9b) — when/which filter produced a record
# ---------------------------------------------------------------------------
def execution_audit(duck, record_id: str) -> list[dict]:
    """Every run that (re)produced ``record_id``, oldest first.

    Each entry: ``{timestamp, where_clause, function_name}``. Because
    re-runs append ``_run`` rows, a changed ``where=`` filter shows up as
    distinct audit rows rather than being lost to first-wins.
    """
    rows = duck.fetchall(
        "SELECT run.timestamp, run.where_clause, inv.function_name "
        "FROM _invocation_output io "
        "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
        "JOIN _run_invocation ri ON ri.invocation_id = io.invocation_id "
        "JOIN _run run ON run.run_id = ri.run_id "
        "WHERE io.output_record_id = ? "
        "ORDER BY run.timestamp",
        [record_id],
    )
    return [
        {"timestamp": ts, "where_clause": wc, "function_name": fn}
        for ts, wc, fn in rows
    ]


# ---------------------------------------------------------------------------
# Single-record provenance (§7) — flat dict for a record's producing call
# ---------------------------------------------------------------------------
def provenance(duck, record_id: str) -> dict | None:
    """``{function_name, function_hash, inputs, constants}`` for ``record_id``.

    ``inputs`` is the list of variable input descriptors; ``constants`` the
    ``{param: value}`` map. ``None`` if the record has no producing invocation.
    """
    inv = producing_invocation(duck, record_id)
    if inv is None:
        return None
    inv_id, fn_name, fn_hash = inv
    var_inputs, constants = invocation_inputs(duck, inv_id)
    return {
        "function_name": fn_name,
        "function_hash": fn_hash,
        "inputs": var_inputs,
        "constants": constants,
    }


# ---------------------------------------------------------------------------
# Abstract pipeline structure (§ schema-blind) — unique fn/type wiring
# ---------------------------------------------------------------------------
def pipeline_structure(duck) -> list[dict]:
    """Unique ``(function_name, function_hash, output_type, input_types)`` tuples.

    Describes how variable *types* flow through functions, independent of data
    instances or schema locations.
    """
    # Exclude synthetic save invocations — they anchor direct-save kwargs, not
    # pipeline functions, and must not appear as nodes in the structure.
    inv_rows = duck.fetchall(
        "SELECT invocation_id, function_name, function_hash FROM _invocation "
        "WHERE function_name != ?",
        [SAVE_FUNCTION_NAME],
    )
    seen: set = set()
    results: list = []
    glue_invs = glue_invocation_ids(duck)
    for inv_id, fn_name, fn_hash in inv_rows:
        if inv_id in glue_invs:
            continue  # a glue hop is not a pipeline step (D5)
        out_types = [
            r[0]
            for r in duck.fetchall(
                "SELECT DISTINCT r.type FROM _invocation_output io "
                "JOIN _record r ON r.record_id = io.output_record_id "
                "WHERE io.invocation_id = ?",
                [inv_id],
            )
        ]
        # Via invocation_inputs (not a raw type join) so a param fed through a
        # glue chain reports its SOURCE variable type — the structure describes
        # how variable types flow, and glue is not a variable type.
        _var_inputs, _consts = invocation_inputs(duck, inv_id)
        in_types = tuple(sorted(i["variable_type"] for i in _var_inputs))
        for out_type in out_types:
            key = (fn_name, fn_hash, out_type, in_types)
            if key in seen:
                continue
            seen.add(key)
            results.append(
                {
                    "function_name": fn_name,
                    "function_hash": fn_hash,
                    "output_type": out_type,
                    "input_types": list(in_types),
                }
            )
    return results


def variable_type_edges(duck) -> list[tuple[str, str]]:
    """Every ``(input_type, output_type)`` pair some recorded call connects.

    One query over the edge tables (``pipeline_structure`` is one query per
    invocation). Internal record types (constants, glue, PathInput, selection
    markers) appear as ordinary nodes, so a walk passes THROUGH a glue hop;
    :func:`related_variable_types` removes them from what it returns. Synthetic
    ``__save__`` calls connect nothing a user ran, so they are left out.
    """
    rows = duck.fetchall(
        "SELECT DISTINCT ri.type, ro.type "
        "FROM _invocation_output io "
        "JOIN _invocation i ON i.invocation_id = io.invocation_id "
        "JOIN _record ro ON ro.record_id = io.output_record_id "
        "JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id "
        "JOIN _record ri ON ri.record_id = ii.input_record_id "
        "WHERE i.function_name != ? AND ri.type != ro.type",
        [SAVE_FUNCTION_NAME],
    )
    return [(src, dst) for src, dst in rows]


def direct_input_types(duck, *, current_only: bool = False) -> dict[str, set]:
    """``{variable type: {direct input variable types}}``, every glued input
    under its SOURCE type. The one owner of that graph: variant pins and
    exclusions (``scidb.store.exclusions``) both read it.

    Glue is resolved per record, unlike :func:`variable_type_edges`, whose
    ``__glue__`` node joins every glued source to every glued output.

    *current_only*: only the calls behind a current record, so an old wiring
    connects nothing.
    """
    current = (
        f" AND ro.record_id IN (SELECT record_id FROM {CURRENT_RECORD_MACRO}() WHERE is_current)"
        if current_only else ""
    )
    rows = duck.fetchall(
        "SELECT DISTINCT ro.type, ri.type, "
        "CASE WHEN ri.type = ? THEN ii.input_record_id END "
        "FROM _invocation_input ii "
        "JOIN _record ri ON ri.record_id = ii.input_record_id "
        "JOIN _invocation_output io ON io.invocation_id = ii.invocation_id "
        "JOIN _record ro ON ro.record_id = io.output_record_id "
        f"WHERE ri.type NOT IN {_types_sql(NON_VARIABLE_INPUT_TYPES)}{current}",
        [GLUE_TYPE, *NON_VARIABLE_INPUT_TYPES],
    )
    glue_rids = [g for _o, _i, g in rows if g is not None]
    glue_src = glue_source_batch(duck, glue_rids) if glue_rids else {}
    parents: dict[str, set] = {}
    for out_type, in_type, glue_rid in rows:
        if glue_rid is not None:
            in_type = (glue_src.get(glue_rid) or {}).get("variable_type") or in_type
        if in_type == out_type or in_type == GLUE_TYPE:
            continue
        parents.setdefault(out_type, set()).add(in_type)
    return parents


def live_type_graph(duck, schema_keys) -> "tuple[dict[str, set], dict[str, frozenset]]":
    """``(parents, saved_keys)`` of the current records: what each variable is
    computed from (:func:`direct_input_types`) and the schema keys it is saved
    at. Read once per :func:`current_record_snapshot`."""
    keys = tuple(schema_keys)

    def read():
        started = time.perf_counter()
        flags = "".join(f', bool_or(s."{k}" IS NOT NULL)' for k in keys)
        saved = {
            row[0]: frozenset(k for k, has in zip(keys, row[1:], strict=True) if has)
            for row in duck.fetchall(
                f"SELECT c.type{flags} FROM {CURRENT_RECORD_MACRO}() c "
                "LEFT JOIN _schema s ON s.schema_id = c.schema_id "
                "WHERE c.is_current GROUP BY c.type"
            )
        }
        parents = direct_input_types(duck, current_only=True)
        logger.debug(
            "live_type_graph: %d variable(s), %d edge(s) in %.1f ms",
            len(saved), sum(len(p) for p in parents.values()),
            (time.perf_counter() - started) * 1000,
        )
        return parents, saved

    return _shared_read(duck, "live_type_graph", keys, read)


def related_variable_types(
    duck, variable: str, direction: str = "upstream",
    edges: "list[tuple[str, str]] | None" = None,
) -> dict[str, int]:
    """Variable types upstream (feeding) or downstream (fed by) *variable*,
    each with its distance in calls (``1`` = a direct input/output; a glue
    hop counts as a call). Internal record types are walked through but never
    returned, and neither is *variable* itself.

    *edges*: :func:`variable_type_edges` already fetched (a caller asking for
    many variables fetches them once).
    """
    if direction not in ("upstream", "downstream"):
        raise ValueError(f"direction must be 'upstream' or 'downstream', got {direction!r}")
    if edges is None:
        edges = variable_type_edges(duck)
    step: dict[str, set[str]] = {}
    for src, dst in edges:
        a, b = (dst, src) if direction == "upstream" else (src, dst)
        step.setdefault(a, set()).add(b)
    found: dict[str, int] = {}
    frontier, distance = {variable}, 0
    seen = {variable}
    while frontier:
        distance += 1
        nxt = set()
        for t in frontier:
            for u in step.get(t, ()):
                if u in seen:
                    continue
                seen.add(u)
                nxt.add(u)
                if u not in INTERNAL_RECORD_TYPES:
                    found[u] = distance
        frontier = nxt
    logger.debug(
        "related_variable_types %s %s: %d type(s) from %d edge(s)",
        direction, variable, len(found), len(edges),
    )
    return found


def variable_types_in_pipeline_order(
    duck, edges: "list[tuple[str, str]] | None" = None
) -> list[str]:
    """Every variable type with a record, sources first: a type comes after
    every type that feeds it (through glue hops too). Ties, and types in a
    cycle (a function reading and writing one type), go by name."""
    if edges is None:
        edges = variable_type_edges(duck)
    types = sorted(
        r[0]
        for r in duck.fetchall(
            f"SELECT DISTINCT type FROM _record WHERE type NOT IN {_types_sql(INTERNAL_RECORD_TYPES)}",
            list(INTERNAL_RECORD_TYPES),
        )
    )
    wanted = set(types)
    # Collapse internal hops: a -> __glue__ -> b counts as a -> b.
    nxt: dict[str, set[str]] = {}
    for src, dst in edges:
        nxt.setdefault(src, set()).add(dst)

    def reach(t: str) -> set[str]:
        out, stack, seen = set(), list(nxt.get(t, ())), set()
        while stack:
            u = stack.pop()
            if u in seen:
                continue
            seen.add(u)
            if u in wanted:
                out.add(u)
            else:
                stack.extend(nxt.get(u, ()))
        return out

    feeds = {t: reach(t) - {t} for t in types}
    indegree = {t: 0 for t in types}
    for t in types:
        for u in feeds[t]:
            indegree[u] += 1
    ready = sorted(t for t in types if indegree[t] == 0)
    order: list[str] = []
    while ready:
        t = ready.pop(0)
        order.append(t)
        for u in sorted(feeds[t]):
            indegree[u] -= 1
            if indegree[u] == 0:
                ready.append(u)
        ready.sort()
    rest = [t for t in types if t not in order]
    if rest:
        logger.debug("variable_types_in_pipeline_order: cycle among %s; ordered by name", rest)
    return order + rest


def has_producing_invocation(duck, record_id: str) -> bool:
    """True if ``record_id`` was produced by a recorded invocation."""
    rows = duck.fetchall(
        "SELECT 1 FROM _invocation_output WHERE output_record_id = ? LIMIT 1",
        [record_id],
    )
    return bool(rows)


def consumed_input_schema_ids(duck, record_ids) -> dict[str, frozenset]:
    """``{record_id: frozenset(schema_id, ...)}`` — the *schema locations* of the
    variable inputs each record's producing invocation consumed.

    This is the semantic identity of a ``where=`` variant (§10, "where= redesign"
    (B)): a ``where=`` filter's only effect on the computation is which input
    records survive it, and the graph already records those as the invocation's
    input edges. Reducing them to their **schema_ids** (stable locations, unlike
    record_ids which change on every input re-save) gives a content-edit-stable key
    that load can match against a freshly-resolved filter — making ``A & B`` and
    ``B & A`` (and other textually-different but equivalent filters) match, which
    the brittle ``where_clause`` string comparison cannot.

    Constants and PathInput specs are excluded (no schema location); NULL schema_ids
    are dropped. Raw records (no producing invocation) get no entry.
    """
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    placeholders = ", ".join(["?"] * len(ids))
    rows = duck.fetchall(
        f"SELECT io.output_record_id, r.schema_id "
        f"FROM _invocation_output io "
        f"JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id "
        f"JOIN _record r ON r.record_id = ii.input_record_id "
        f"WHERE io.output_record_id IN ({placeholders}) "
        f"AND r.type NOT IN {_types_sql(NON_VARIABLE_INPUT_TYPES)} "
        f"AND r.schema_id IS NOT NULL",
        ids + list(NON_VARIABLE_INPUT_TYPES),
    )
    acc: dict[str, set] = {}
    for rid, schema_id in rows:
        acc.setdefault(rid, set()).add(schema_id)
    return {rid: frozenset(s) for rid, s in acc.items()}


# ---------------------------------------------------------------------------
# Node completeness (§9c) — expected vs. present invocation membership
# ---------------------------------------------------------------------------
def present_invocation_schema_pairs(duck, inv_ids) -> set:
    """``{(invocation_id, schema_id)}`` actually produced — i.e. each invocation
    paired with the schema locations where it emitted an output record.

    Granularity is per (invocation, schema_id), not per invocation, because a
    PathInput-only function has no per-combo bindings → all its combos share one
    invocation_id, distinguished only by the output's schema location. For
    variable-input functions each combo already has a distinct invocation_id, so
    this reduces to plain invocation presence.

    An output whose data was deleted is kept as lineage (plan D2) but does not
    count: ``deleted_records.has_data_sql``. Without it a deleted or cleared
    result would leave its node green.
    """
    from scidb.store.deleted_records import has_data_sql

    ids = list(inv_ids)
    if not ids:
        return set()
    placeholders = ", ".join(["?"] * len(ids))
    rows = duck.fetchall(
        f"SELECT DISTINCT io.invocation_id, r.schema_id "
        f"FROM _invocation_output io "
        f"JOIN _record r ON r.record_id = io.output_record_id "
        f"WHERE io.invocation_id IN ({placeholders}) AND {has_data_sql('r')}",
        ids,
    )
    return {(r[0], r[1]) for r in rows}


def invocations_not_replaced(duck, inv_ids) -> set:
    """*inv_ids* without the calls whose every result was deleted while another
    of them still has data for the same variables: the step was run again
    another way, so the old call is history. A call whose variable nothing else
    provides is kept: after a clear, that one is still to be run."""
    from scidb.store.deleted_records import has_data_sql

    rows = _chunked_in(
        duck,
        f"SELECT io.invocation_id, r.type, bool_or({has_data_sql('r')}) "
        f"FROM _invocation_output io JOIN _record r ON r.record_id = io.output_record_id "
        f"WHERE io.invocation_id IN ({{ph}}) GROUP BY 1, 2",
        list(inv_ids),
    )
    provided = {t for _inv, t, live in rows if live}
    has_data = {inv for inv, _t, live in rows if live}
    unprovided = {inv for inv, t, _live in rows if t not in provided}
    saved_nothing = set(inv_ids) - {inv for inv, _t, _live in rows}
    return has_data | unprovided | saved_nothing


def function_variant_configs(duck, fn_name: str) -> list[dict]:
    """Distinct config "shapes" ``fn_name`` has been invoked with (from the graph).

    Each config: ``{input_types: {param: type}, selectors: {param: selector},
    across_variants: [param, ...],
    constants: {param: value}, path_inputs: {param: to_key-json},
    as_table: [...], distribute: bool, invocation_ids: {inv_id, ...}}``.
    Deduped fn-hash-independently — a config is the call's wiring (which
    input *types*, which constants, which flags), the graph-derived
    equivalent of the old ``list_pipeline_variants`` grouping. Used to
    predict expected invocation_ids for input data that exists now but may
    not have been run yet, and (via :func:`config_call_id` +
    ``invocation_ids``) to scope node-state checks to one call site.

    Read once per function in a canvas build (:func:`_shared_read`), however
    many call sites the function has. Each caller gets its own config dicts;
    the values inside them are shared, so do not change those.
    """
    shared = _shared_read(
        duck, "variant_configs", fn_name, lambda: _read_function_variant_configs(duck, fn_name)
    )
    return [dict(cfg) for cfg in shared]


def _read_function_variant_configs(duck, fn_name: str) -> list[dict]:
    """:func:`function_variant_configs`, read from the database."""
    inv_rows = duck.fetchall(
        "SELECT invocation_id, as_table, distribute, across_variants, iteration_level "
        "FROM scidb_invocation() WHERE function_name = ?",
        [fn_name],
    )
    configs: dict = {}
    glue_invs = glue_invocation_ids(duck)
    # A glue hop is not a pipeline step (D5).
    inv_rows = [row for row in inv_rows if row[0] not in glue_invs]
    # Every edge of every invocation in one read — this ran three queries per
    # invocation, once per call site on every canvas build (cleanup-audit F15).
    edges_by_inv = invocation_edges_batch(duck, [row[0] for row in inv_rows])
    # {inv: {param: PathOutput name}} — which named figure each call wrote.
    names_by_inv = path_outputs_batch(duck, [row[0] for row in inv_rows])
    for inv_id, as_table, distribute, across_variants, iteration_level in inv_rows:
        edges = edges_by_inv.get(inv_id) or {}
        # None (no level recorded) stays None and is inferred below.
        level = None if iteration_level is None else tuple(iteration_level)
        var_inputs = edges.get("var_inputs", [])
        constants = edges.get("constants", {})
        pooled = sorted(across_variants or [])
        # selectors per param from the edges (raw JSON strings)
        selectors = dict(edges.get("selectors", {}))
        path_outputs = dict(names_by_inv.get(inv_id) or {})
        # The call-site fields through the ONE backward mapping
        # (call_site_cfg): variable types (with Merge keys), raw constants,
        # PathInput specs, and the glue chain of every head. Two call sites
        # differing only by their glue are different wirings.
        site_cfg = call_site_cfg(
            edges,
            as_table=as_table,
            distribute=distribute,
            across_variants=across_variants,
            path_outputs=path_outputs,
        )
        input_types = site_cfg["input_types"]
        glue_chains = site_cfg["glue_chains"]
        path_inputs = site_cfg["path_inputs"]
        # Glued Parameter / PathInput heads: the edge the call recorded binds
        # the virtual glue record (a fixed rid per raw value or PathInput,
        # chain and glued value), so prediction replays it as recorded
        # instead of re-running the glue.
        constant_glue = {
            p: g["glue_record_id"] for p, g in edges.get("constant_glue", {}).items()
        }
        pathinput_glue = {
            p: g["glue_record_id"] for p, g in edges.get("pathinput_glue", {}).items()
        }
        display = dict(edges.get("display") or {})
        at = sorted(as_table) if as_table else []
        # Everything about the config EXCEPT which version of its glue ran.
        # Configs equal here are one wiring run under successive glue
        # versions (:func:`drop_superseded_glue_versions`).
        wiring_key = (
            # Named outputs are which figure (identity); display text is a
            # newer version of it, but its invocations carry other ids, so the
            # predictor needs each set as recorded.
            tuple(sorted(path_outputs.items())),
            constants_identity_key(display),
            tuple(sorted(input_types.items())),
            tuple(sorted(selectors.items())),
            constants_identity_key(constants),
            tuple(sorted(path_inputs.items())),
            # Glue NAMES: a different chain is a different call site.
            tuple(sorted((p, names) for p, (_h, names) in glue_chains.items())),
            constants_identity_key(site_cfg["glue_extras"]),
            tuple(at),
            distribute_option(distribute),
            tuple(pooled),
            # A different level is a different config: its invocations carry a
            # different identity, so the predictor must rebuild them with it.
            level,
            # Likewise a different narrowing below that level.
            edges.get("selection"),
        )
        # The glue VERSION: body hashes (chain hash) and the virtual records
        # derived from them (a constant's also folds in the glued value).
        glue_version = (
            tuple(sorted((p, h) for p, (h, _names) in glue_chains.items())),
            tuple(sorted(constant_glue.items())),
            tuple(sorted(pathinput_glue.items())),
        )
        key = (wiring_key, glue_version)
        if key not in configs:
            configs[key] = {
                "input_types": input_types,
                "selectors": selectors,
                "constants": constants,
                # {param: virtual glue rid} for Parameter-fed glued constants.
                "constant_glue": constant_glue,
                # {param: virtual glue rid} for PathInput-fed glue.
                "pathinput_glue": pathinput_glue,
                "path_inputs": path_inputs,
                "glue_chains": glue_chains,
                # {param: bool} (call_site_cfg): which virtual-rid recipe
                # _glue_virtualize must rebuild.
                "glue_whole_table": site_cfg["glue_whole_table"],
                # {param: {glue: {argument: value}}} (call_site_cfg).
                "glue_extras": site_cfg["glue_extras"],
                "as_table": at,
                # {param: PathOutput name} (scidb.model.figure_identity).
                "path_outputs": path_outputs,
                # {param: value} of display-only constants (scidb.model.display).
                "display": display,
                "distribute": distribute_option(distribute),
                # The inputs this call pooled across every variant group
                # (AcrossVariants) — the stored fact the predictor and the
                # backward call id read; nothing on the edges says it.
                "across_variants": pooled,
                # The level the config ran at (docs/claude/
                # iteration-level-identity.md), or None when unrecorded.
                "iteration_level": None if level is None else list(level),
                # The axis this config narrowed by (SelectionAxis.to_json), or None.
                "selection": edges.get("selection"),
                # Equal for every glue version of one wiring.
                "wiring_key": wiring_key,
                "invocation_ids": set(),
            }
        configs[key]["invocation_ids"].add(inv_id)

    # Where each config ITERATED, read off its own outputs — what the
    # predictor needs to bind an aggregated input as one edge set rather than
    # one edge per invocation (see _predict_config_invocations). One batched
    # query per config, never per record.
    schema_keys = list(getattr(duck, "dataset_schema", None) or [])
    for cfg in configs.values():
        cfg["schema_keys"] = schema_keys
        # The RECORDED level is the fact; reading it off the outputs is the
        # fallback for an invocation that has none.
        if cfg["iteration_level"] is not None:
            cfg["iterated_keys"] = list(cfg["iteration_level"])
        else:
            cfg["iterated_keys"] = (
                iterated_keys_for_invocations(duck, cfg["invocation_ids"], schema_keys)
                if schema_keys
                else None
            )
    return list(configs.values())


#: Config fields that describe one recorded call, not what the call was.
_CONFIG_BOOKKEEPING = ("invocation_ids", "wiring_key", "schema_keys", "iterated_keys")


def log_configs_sharing_a_call_id(fn_name: str, configs: list[dict]) -> None:
    """Say, at INFO, which fields differ between configs of ONE call site.

    Diagnostic only. Each config of a call site is predicted separately, so
    two of them double the expected set, and the node is red whenever one of
    them can no longer be written. From outside that reads `N expected
    invocation(s) not present` with nothing naming the second config
    (scistack-debug.log 2026-12-11 15:27, ``filterDelsys``: ``matched 2/2
    config(s)``, 14 present, 14 missing, and no line saying how the two
    differed). The call id ignores glue body hashes, selectors, display
    constants, the level and a selection, so those are what can show up here.
    """
    by_call: dict = {}
    for cfg in configs:
        by_call.setdefault(config_call_id(fn_name, cfg), []).append(cfg)
    for cid, group in by_call.items():
        if len(group) < 2:
            continue
        differing = {
            field: [repr(c.get(field)) for c in group]
            for field in sorted(set().union(*group))
            if field not in _CONFIG_BOOKKEEPING
            and len({repr(c.get(field)) for c in group}) > 1
        }
        logger.info(
            "expected_invocations(%s): call_id=%s has %d recorded config(s) "
            "(%s invocation(s) each); they differ in %s",
            fn_name,
            cid,
            len(group),
            [len(c["invocation_ids"]) for c in group],
            differing or "nothing but their invocations",
        )


def drop_superseded_glue_versions(duck, fn_name: str, configs: list[dict]) -> list[dict]:
    """``configs`` without the older glue versions of each wiring.

    THE owner of "which glue version of a call site is expected". An edited
    glue body (or a glued constant whose value changed) is a new VERSION at
    the same call site, exactly like an edited function body. The function's
    version is passed in live (``fn_hash``), so an old one is never predicted.
    A glue's version is read from history, so until 2026-12-11 every version
    ever run stayed a config of its own and was predicted over the current
    inputs forever. Once an input was saved again, the old version's
    invocations over the new records could never be written, and the node
    read red after every clean run (scistack-debug.log 2026-12-11 15:27,
    ``state(filterDelsys ...): red (up_to_date=14, stale=0, missing=14)``).

    Configs sharing ``wiring_key`` (:func:`function_variant_configs`) differ
    only by glue version. The one whose outputs were saved last is current;
    the rest are dropped. Save time, not ``_run``: a terminal MATLAB run
    leaves no ``_run`` row. No query unless some wiring has two versions.

    Limit: a glue edited and NOT yet re-run is not seen here (the newest
    recorded version is still the old one). ``skip_computed`` sees it at run
    time, as before.
    """
    by_wiring: dict = {}
    for cfg in configs:
        by_wiring.setdefault(cfg.get("wiring_key"), []).append(cfg)
    contested = [g for k, g in by_wiring.items() if k is not None and len(g) > 1]
    if not contested:
        return configs
    inv_ids = sorted({i for g in contested for c in g for i in c["invocation_ids"]})
    saved_at = dict(
        _chunked_in(
            duck,
            "SELECT io.invocation_id, MAX(rs.timestamp) "
            "FROM _invocation_output io "
            "JOIN _record_save rs ON rs.record_id = io.output_record_id "
            "WHERE io.invocation_id IN ({ph}) GROUP BY io.invocation_id",
            inv_ids,
        )
    )

    def _last_saved(cfg: dict) -> str:
        return max(
            (str(saved_at[i]) for i in cfg["invocation_ids"] if saved_at.get(i)),
            default="",
        )

    dropped: set = set()
    for group in contested:
        # Ties (never saved): the greatest invocation id, deterministically.
        ranked = sorted(
            group, key=lambda c: (_last_saved(c), max(c["invocation_ids"]))
        )
        keep = ranked[-1]
        dropped.update(id(c) for c in ranked[:-1])
        logger.info(
            "expected_invocations(%s): %d superseded glue version(s) of one "
            "wiring left out of the expected set (glue chains %s, last saved "
            "%s); the current one is %s, last saved %s",
            fn_name,
            len(ranked) - 1,
            [
                {p: h for p, (h, _n) in (c.get("glue_chains") or {}).items()}
                for c in ranked[:-1]
            ],
            [_last_saved(c) or "never" for c in ranked[:-1]],
            {p: h for p, (h, _n) in (keep.get("glue_chains") or {}).items()},
            _last_saved(keep) or "never",
        )
    return [c for c in configs if id(c) not in dropped]


def check_recorded_selectors(
    duck,
    fn_name: str,
    asked: "dict | None",
    *,
    context: str = "",
) -> list[str]:
    """Read half of the input-binding round trip: what history RECORDED for
    this function versus what this run is about to BIND. Returns the params
    whose recorded selection is being dropped.

    Three outcomes, and only one of them is a problem
    (``docs/claude/input-binding-round-trip.md`` §5):

    * recorded a selection, this run binds none → **WARN**. The selection was
      LOST — a GUI re-run that failed to carry it, a node config that was
      never read — and the function is about to receive the whole variable.
    * both present and different → **INFO**. A user changing their mind, which
      ``_build_skip_hook`` already treats as ordinary ("selector for X
      changed" → recompute).
    * this run binds one and history has none → silent. A new selection.

    Deliberately NOT part of ``_build_skip_hook``, which does the same
    comparison per combo: that hook exists only when ``skip_computed and not
    dry_run and outputs and active_db is not None``, and a lost selection has
    nothing to do with caching. One query at run entry, log-only, never
    changes what runs.
    """
    from scidb.provenance.intent import describe_columns, parse_selector, same_columns
    from scidb.model.log import Log

    asked = asked or {}
    try:
        configs = function_variant_configs(duck, fn_name)
    except Exception as exc:  # pragma: no cover - diagnostics must never fail a run
        Log.debug(f"[selector-check] {fn_name}: no recorded configs ({exc})")
        return []

    # The union across recorded configs: a param that EVER ran with a
    # selection is one whose selection this run can lose. Two configs
    # disagreeing about a param is itself ordinary (the user changed it), so
    # the first recorded selection is enough to ask the question.
    recorded: dict = {}
    for cfg in configs:
        for param, sel in (cfg.get("selectors") or {}).items():
            parsed = parse_selector(sel)
            if parsed:
                recorded.setdefault(param, parsed)

    where = f" {context}" if context else ""
    lost = []
    for param, rec in recorded.items():
        if param not in asked:
            continue  # different wiring; not this call site's business
        current = parse_selector(asked.get(param))
        if current is None:
            lost.append(param)
            Log.warn(
                f"[selector-dropped] {fn_name}{where}: input '{param}' ran "
                f"before with {describe_columns(rec)} ({rec}) and this run "
                f"binds the WHOLE variable. If that is deliberate, nothing is "
                f"wrong; if not, the selection was lost between history and "
                f"this call — see docs/claude/input-binding-round-trip.md §4."
            )
        elif not same_columns(current, rec):
            Log.info(
                f"[selector-changed] {fn_name}{where}: input '{param}' "
                f"{describe_columns(rec)} → {describe_columns(current)}; "
                f"this is a different computation and will recompute."
            )
    return lost


def filtered_functions(duck) -> set:
    """The functions with a recorded call that filtered an input by a derived
    key (:func:`filtered_edges`)."""
    invocations = {inv for inv, _param, _sel in filtered_edges(duck)}
    if not invocations:
        return set()
    return {
        name for (name,) in _chunked_in(
            duck,
            "SELECT DISTINCT r.function_name FROM _run_invocation ri "
            "JOIN _run r ON r.run_id = ri.run_id WHERE ri.invocation_id IN ({ph})",
            sorted(invocations),
        )
    }


def latest_runs(duck, fn_names) -> dict:
    """``{fn_name: {"run_id", "timestamp", "origin", "selectors",
    "by_output"}}`` — each function's most recent execution and what it
    actually bound. ``by_output`` is ``{variable: the same, for the newest
    run that wrote it}``: two steps of one function are told apart by what
    they write, and only that run says what the step's results are.

    ``origin`` is which surfaces that run read (``gui`` / ``script`` /
    ``replay``; ``None`` for a row older than the column). ``selectors`` is
    ``{param: selection}`` unioned over the run's invocations, parsed into
    the canonical shape.

    This is the fact a canvas needs to say "stated here, not used by the
    last run": a statement in the intent store beside a latest run whose
    origin does not read the store, or whose recorded selection differs from
    the statement, is intent the user can see and the data does not reflect.
    Batched by function so a canvas render asks once, not once per node.
    """
    from scidb.provenance.intent import parse_selector

    names = sorted({n for n in fn_names if n and n != SAVE_FUNCTION_NAME})
    if not names:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT r.function_name, r.run_id, r.timestamp, r.origin "
        "FROM _run r "
        "JOIN (SELECT function_name, MAX(timestamp) AS ts FROM _run "
        "      WHERE function_name IN ({ph}) GROUP BY function_name) latest "
        "  ON latest.function_name = r.function_name AND latest.ts = r.timestamp",
        names,
    )
    out: dict = {}
    for fn_name, run_id, ts, origin in rows:
        # Two runs in one timestamp: keep the greater run_id, deterministically.
        prev = out.get(fn_name)
        if prev is not None and prev["run_id"] >= run_id:
            continue
        out[fn_name] = {
            "run_id": run_id,
            "timestamp": ts,
            "origin": origin,
            "selectors": {},
            "by_output": {},
        }
    if not out:
        return out
    for fn_name, variable, run_id, ts, origin in _chunked_in(
        duck,
        "SELECT r.function_name, rec.type, "
        "       arg_max(r.run_id, (r.timestamp, r.run_id)), max(r.timestamp), "
        "       arg_max(COALESCE(r.origin, ''), (r.timestamp, r.run_id)) "
        "FROM _run r "
        "JOIN _run_invocation ri ON ri.run_id = r.run_id "
        "JOIN _invocation_output io ON io.invocation_id = ri.invocation_id "
        "JOIN _record rec ON rec.record_id = io.output_record_id "
        "WHERE r.function_name IN ({ph}) GROUP BY r.function_name, rec.type",
        list(out),
    ):
        out[fn_name]["by_output"][variable] = {
            "run_id": run_id, "timestamp": ts, "origin": origin or None, "selectors": {},
        }
    wanted: dict[str, list[dict]] = {}
    for last in out.values():
        for entry in (last, *last["by_output"].values()):
            wanted.setdefault(entry["run_id"], []).append(entry)
    sel_rows = _chunked_in(
        duck,
        "SELECT DISTINCT ri.run_id, ii.param_name, ii.selector "
        "FROM _run_invocation ri "
        "JOIN _invocation_input ii ON ii.invocation_id = ri.invocation_id "
        "WHERE ri.run_id IN ({ph}) AND ii.selector IS NOT NULL ORDER BY 1, 2, 3",
        list(wanted),
    )
    for run_id, param, selector in sel_rows:
        parsed = parse_selector(selector)
        for entry in wanted[run_id] if parsed else ():
            entry["selectors"].setdefault(param, parsed)
    return out


def recorded_schema_keys(
    duck, fn_name: str, schema_keys, call_ids=None, *, within=None, invocation_ids=None
) -> list[str] | None:
    """The schema keys *fn_name* ITERATED on its most recent run
    (:func:`last_ran`), in dataset order — or ``None`` when it has never run.

    The level the run recorded (``_invocation.iteration_level``). The rest of
    this paragraph is for an invocation without one: read off the records that
    run produced: the schema columns populated on
    their ``_schema`` rows are the keys the run iterated (a ``distribute``
    run saves one level below where it iterated, so its deepest populated
    key is dropped). A run that produced DATASET-level records — no schema
    key at all, one call over everything — answers ``[]``, which is a real
    level and not the same as ``None`` (no history). Note the for_each
    spelling is the other way round: ``schema_keys=None`` iterates nothing
    (one call), ``schema_keys=[]`` iterates every key — the caller that
    turns this answer into a for_each argument maps ``[]`` to ``None``. This is the ``schema_location`` aspect's FACT — history
    as the floor (rule 4 of docs/claude/intent-and-fact.md): a re-run from
    the canvas with no level chosen on the node should run where the
    function ran, not at every key the dataset has. Defaulting to every key
    is how a trial-level step re-run from the GUI fanned out to cycle level
    and wrote ten records per trial (test_dag_runs, 2026-09-19).

    ``call_ids`` scopes the answer to those call sites — one canvas node's
    CURRENT wiring (``scidb.run.schema_level``, 2026-09-23). Without it the answer
    is the function NAME's latest run, which another node of the same
    function can have produced (cleanup-audit F24); only callers with no node
    (the CLI) should omit it. ``invocation_ids``: the same limit, for a
    caller that already has the call sites' invocations.

    ``within``: a key scope (None: the one the caller is in). Only results at
    locations inside it count, so one tab's run never sets another tab's
    level (2026-12-23). None recorded there is None.
    """
    return last_ran(
        duck, fn_name, schema_keys, call_ids, within=within, invocation_ids=invocation_ids
    )[0]


def last_ran(
    duck, fn_name: str, schema_keys, call_ids=None, *, within=None, invocation_ids=None
) -> tuple:
    """``(level, newest save)``: :func:`recorded_schema_keys` (arguments and
    rule there), and the ``_record_save`` timestamp of the newest result the
    same call sites saved in ANY scope. ``(None, None)``: none in this one."""
    from scidb.store import key_scope

    keys = list(schema_keys or [])
    if not keys:
        return None, None
    scope = key_scope.current() if within is None else key_scope.normalize(within)
    scope = {k: v for k, v in scope.items() if k in keys}
    never = (None, None)
    cols = ", ".join(f's."{k}"' for k in keys)
    if call_ids is not None and invocation_ids is None:
        # Scoped to ONE node's call sites (cleanup-audit F24). A call site set
        # with no invocations (a new or rewired node) has no history — None,
        # so the caller falls through to the inputs rule.
        wanted = {c for c in call_ids if c}
        invocation_ids = {
            inv
            for cfg in function_variant_configs(duck, fn_name)
            if config_call_id(fn_name, cfg) in wanted
            for inv in cfg.get("invocation_ids") or ()
        }
    params: list = [fn_name]
    only = ""
    if invocation_ids is not None:
        if not invocation_ids:
            return never
        only = "AND ri.invocation_id IN (SELECT unnest(?::VARCHAR[])) "
        params.append(sorted(invocation_ids))
    inside, inside_params = key_scope.sql_predicate(scope)
    rows = duck.fetchall(
        f"SELECT DISTINCT inv.iteration_level, inv.distribute, "  # noqa: S608 - keys are the dataset's own
        "(SELECT MAX(rs.timestamp) FROM _record_save rs "
        " JOIN _invocation_output o ON o.output_record_id = rs.record_id "
        " JOIN _invocation i ON i.invocation_id = o.invocation_id "
        f" WHERE i.function_name = ? {only.replace('ri.', 'i.')}), {cols} "
        "FROM _run_invocation ri "
        "JOIN _run run ON run.run_id = ri.run_id "
        "JOIN scidb_invocation() inv ON inv.invocation_id = ri.invocation_id "
        "JOIN _invocation_output io ON io.invocation_id = ri.invocation_id "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "LEFT JOIN _schema s ON s.schema_id = r.schema_id "
        f"WHERE inv.function_name = ? {only}AND {inside} "
        "QUALIFY dense_rank() OVER (ORDER BY run.timestamp DESC, ri.run_id DESC) = 1",
        [*params, *params, *inside_params],
    )
    if not rows:
        return never
    populated: set[str] = set()
    targets: set[str] = set()
    for level, distribute, _saved, *values in rows:
        if level is not None and set(level) <= set(keys):  # else: a key since renamed
            populated.update(level)
            continue
        option = distribute_option(distribute)
        if isinstance(option, str):
            targets.add(option)
        populated.update(k for k, v in zip(keys, values) if v is not None)
    out = _drop_distribute_targets(keys, populated, targets)
    logger.debug("[schema-level] %s last ran over %s%s", fn_name, out,
                 f" within {key_scope.describe(scope)}" if scope else "")
    return out, rows[0][2]


def _drop_distribute_targets(keys, populated, targets) -> list[str]:
    """The iterated keys from a distributed run's output keys: each named
    target (``distribute="trial"``) is dropped by name, wherever it sits in
    the key order. (``distribute=True``, refused since 2026-12-06, dropped
    "the deepest key"; a row stored before then is read as not distributed.)"""
    return [k for k in keys if k in populated and k not in targets]


def variable_schema_keys(duck, type_names, schema_keys, *, within=None) -> dict[str, list[str]]:
    """``{type_name: [schema keys its records populate, in dataset order]}``
    — a variable's LEVEL, read off its records that still have data and lie
    inside the key scope *within* (None: the one the caller runs in). One
    variable can hold trials on the 6MWT tab and none on 5x STS; until
    2026-12-26 each tab got both tabs' keys.

    A subject-level variable answers ``["subject"]``; a cycle-level one every
    key; a DATASET-level one (saved with no keys at all) ``[]``. A type with
    no records is absent — the two are different answers: "no key" is a
    level, "no records" is no information. Batched over *type_names* in one
    query, because a canvas render asks this for every input of every node.
    """
    from scidb.store import key_scope
    from scidb.store.deleted_records import has_data_sql

    keys = list(schema_keys or [])
    names = sorted({n for n in (type_names or []) if n})
    if not keys or not names:
        return {}
    scope = key_scope.current() if within is None else key_scope.normalize(within)
    inside, params = key_scope.sql_predicate({k: v for k, v in scope.items() if k in keys})
    cols = ", ".join(f'MAX(CASE WHEN s."{k}" IS NOT NULL THEN 1 ELSE 0 END)' for k in keys)
    rows = _chunked_in(
        duck,
        f"SELECT r.type, {cols} "  # noqa: S608 - keys are the dataset's own
        "FROM _record r LEFT JOIN _schema s ON s.schema_id = r.schema_id "
        f"WHERE r.type IN ({{ph}}) AND {has_data_sql('r')} AND {inside} GROUP BY r.type",
        names,
        params,
    )
    return {
        type_name: [k for k, flag in zip(keys, flags) if flag]
        for type_name, *flags in rows
    }


def finest_schema_keys(levels, schema_keys, tree=None) -> list[str]:
    """The iteration level a set of inputs implies, in dataset order: every
    key ANY of them carries, or, when those keys do not lie on one branch (an
    item input beside a person input), the keys EVERY input carries
    (``scifor.schema.SchemaTree.default_level``, the one owner of that rule).

    Two inputs at different levels do not conflict — the run iterates the
    union, and an input without a key broadcasts across it
    (``docs/claude/coarse-level-inputs.md``). ``[subject, trial]`` beside
    ``[subject, session]`` iterates ``subject, session, trial``.
    """
    from scifor.schema import tree_for

    tree = tree or tree_for(schema_keys or [])
    known = set(tree.keys)
    return list(
        tree.default_level([[k for k in (level or []) if k in known] for level in levels or []])
    )


def call_site_cfg(
    edges: dict,
    *,
    as_table=None,
    distribute=False,
    across_variants=None,
    path_outputs=None,
) -> dict:
    """The call-site fields of one recorded call, from its edges
    (:func:`invocation_edges_batch`) and its stored run options.

    THE one backward mapping from history to what :func:`config_call_id`
    hashes. Every backward reader goes through it: ``pipeline_variants``,
    ``function_variant_configs`` and ``invocation_call_ids_batch``. Until
    2026-12-08 each built these fields itself, and the trace-tree reader
    (``invocation_call_ids_batch``) silently dropped ``across_variants`` and
    ``path_outputs`` and counted display-only constants as identity, so its
    call ids disagreed with the canvas's for those calls. A new call-site
    field is added here and nowhere else on the backward side.

    Returns ``input_types`` (variables, with Merge keys), ``constants`` (raw
    values, display-only excluded), ``path_inputs``, ``glue_chains``
    (``{param: (chain_hash, names)}`` over every head), ``glue_whole_table``
    (``{param: bool}``, variable heads: ``_invocation.glue_whole_table`` as the
    hop stored it), ``glue_extras``
    (``{param: {glue: {argument: value}}}``), and the run options
    in the spelling ``RunOptions.from_config`` reads.
    """
    var_inputs = edges.get("var_inputs") or []
    input_types = {i["param_name"]: i["variable_type"] for i in var_inputs}
    input_types.update(edges.get("merges") or {})
    glue_chains = {
        i["param_name"]: (i["glue_chain_hash"], tuple(i["glue_chain"]))
        for i in var_inputs
        if i.get("glue_chain")
    }
    # Only a variable head's virtual rid folds in a set signature, so only
    # its mode is carried (query._glue_virtualize reads it).
    glue_whole_table = {
        i["param_name"]: bool(i.get("glue_whole_table"))
        for i in var_inputs
        if i.get("glue_chain")
    }
    glue_extras = {
        i["param_name"]: i["glue_extras"] for i in var_inputs if i.get("glue_extras")
    }
    for head_key in ("constant_glue", "pathinput_glue"):
        glue_chains.update(
            {
                p: (g["glue_chain_hash"], tuple(g["glue_chain"]))
                for p, g in (edges.get(head_key) or {}).items()
                if g.get("glue_chain")
            }
        )
        glue_extras.update(
            {
                p: g["glue_extras"]
                for p, g in (edges.get(head_key) or {}).items()
                if g.get("glue_extras")
            }
        )
    return {
        "input_types": input_types,
        "constants": dict(edges.get("constants") or {}),
        "path_inputs": dict(edges.get("path_inputs") or {}),
        "glue_chains": glue_chains,
        "glue_whole_table": glue_whole_table,
        # {param: {glue name: {argument: value}}}: the glue's constant extra
        # inputs, read back from the hop's extra edges (call site, by value).
        "glue_extras": glue_extras,
        "as_table": sorted(as_table) if as_table else [],
        "distribute": distribute_option(distribute),
        "across_variants": sorted(across_variants or []),
        "path_outputs": dict(path_outputs or {}),
    }


def config_call_id(fn_name: str, cfg: dict) -> str:
    """The call-site id a variant config reconstructs to.

    The stored config mapped onto :class:`scidb.run.foreach_config.CallSite` —
    the same type the forward ``ForEachConfig.to_call_id`` fills from live
    inputs, so the two directions agree by construction (this function
    only says which cfg field is which). PathInput specs ride in ``inputs``
    as their ``to_key()``; glue contributes NAMES, not hashes (an edited
    glue body is a new version at the same call site).
    """
    from scidb.run.foreach_config import CallSite, RunOptions

    return CallSite(
        fn_name=fn_name,
        inputs={**cfg.get("input_types", {}), **cfg.get("path_inputs", {})},
        constants=cfg.get("constants", {}),
        options=RunOptions.from_config(cfg),
        glue={p: names for p, (_h, names) in (cfg.get("glue_chains") or {}).items()},
        glue_extras=cfg.get("glue_extras") or {},
        path_outputs=cfg.get("path_outputs") or {},
    ).call_id


def pipeline_variants(
    duck, output_type: str | None = None, *, include_history: bool = False
) -> list[dict]:
    """Distinct pipeline step variants, derived from the graph.

    **Scope: live by default** (docs/claude/live-vs-history.md). A variant none
    of whose records is current (``live_record_count == 0``: deleted, cleared
    or superseded) is history and is returned only with ``include_history``.
    A reader that needs every call a project ever made (identity, adoption,
    re-running a recorded call) passes ``include_history=True`` and says why.

    A variant is one ``(output_type, function_name, input_types, constants,
    glue, run options)`` combination — config-level (fn-hash- and
    instance-independent). Synthetic ``__save__`` invocations are
    excluded (they are not pipeline steps).

    ``output_num`` is **reported but not part of that identity** — see the
    comment at the group key for why it only ever split things that are not
    different variants.

    Each dict: ``function_name``, ``output_type``, ``call_id`` (the
    reconstructed ``CallSite``'s id — the same type the forward
    ``ForEachConfig.to_call_id`` fills, so they match by construction),
    ``input_types`` (param→type), ``constants`` (param→typed value),
    ``parameter_names`` (param→declared Parameter name, recorded ones only),
    ``run_options`` (:func:`run_options_label`), ``output_num`` (int|None),
    ``record_count`` (distinct output records), ``function_hash``, and — added
    2026-09-22, see :func:`_annotate_variants` — ``first_saved``,
    ``last_saved``, ``schema_ids``, ``current``, ``current_record_count`` and
    ``live_record_count`` (its records that are current by THE rule,
    ``scidb_current_record()``; 0 = the variant is history only).

    ``output_num`` names which output OF THE INVOCATION a record is, which is
    the signature slot only sometimes; see ``get_aggregated_variants`` for the
    two cases where it is not.
    """
    import time as _time

    from scidb.model.log import Log

    # Per-phase totals. Until 2026-09-24 this loop issued four queries PER
    # INVOCATION (~4.8 s on 843 invocations, cleanup-audit F15/F16); every
    # phase is now one batched read.
    timings: dict[str, float] = {}

    def _add(phase: str, t0: float) -> None:
        timings[phase] = timings.get(phase, 0.0) + (_time.perf_counter() - t0)

    _t_all = _time.perf_counter()
    inv_rows = duck.fetchall(
        "SELECT invocation_id, function_name, as_table, distribute, across_variants, "
        "function_hash FROM scidb_invocation() WHERE function_name != ?",
        [SAVE_FUNCTION_NAME],
    )

    groups: dict = {}  # group_key -> info dict
    group_records: dict = {}  # group_key -> set(output_record_id)
    glue_invs = glue_invocation_ids(duck)
    # A glue hop is not a pipeline step (D5).
    inv_rows = [row for row in inv_rows if row[0] not in glue_invs]
    step_ids = [row[0] for row in inv_rows]
    _t = _time.perf_counter()
    edges_by_inv = invocation_edges_batch(duck, step_ids)
    _add("invocation_edges", _t)
    _t = _time.perf_counter()
    outputs_by_inv = invocation_outputs_batch(duck, step_ids)
    _add("outputs", _t)
    _t = _time.perf_counter()
    steps_by_inv = run_steps_by_invocation(duck)
    _add("steps", _t)
    names_by_inv = path_outputs_batch(duck, step_ids)
    _no_edges = {
        "var_inputs": [],
        "constants": {},
        "path_inputs": {},
        "selectors": {},
        "declared_names": {},
        "constant_glue": {},
        "pathinput_glue": {},
    }

    _t_group = _time.perf_counter()
    for inv_id, fn_name, as_table, distribute, across_variants, fn_hash in inv_rows:
        edges = edges_by_inv.get(inv_id, _no_edges)
        var_inputs, constants = edges["var_inputs"], edges["constants"]
        input_types = {i["param_name"]: i["variable_type"] for i in var_inputs}
        pooled = sorted(across_variants or [])
        # The column selections the call used (`_invocation_input.selector`,
        # `{"columns": [...], "iterate": bool}`), so a target derived from
        # history re-runs with the columns it ran with — a Python
        # `Var["col"]` was invisible to the GUI's Run button until 2026-09-19.
        #
        # The same edges carry `declared_name`: which declared Parameter fed
        # a constant argument (cleanup-audit B1).
        selectors = {p: json.loads(sel) for p, sel in edges["selectors"].items()}
        parameter_names = {
            p: declared
            for p, declared in edges["declared_names"].items()
            if p in constants
        }
        # Which DECLARED PathInput fed each PathInput argument, where the run
        # recorded it — what groups PathInput-fed steps (cleanup-audit F38).
        path_input_names = {
            p: declared
            for p, declared in edges["declared_names"].items()
            if p in edges["path_inputs"]
        }
        # PathInput specs ride in input_types as their to_key() JSON string —
        # preserves the legacy contract (get_aggregated_variants parses them) and
        # call_id parity (forward to_call_id includes them in __inputs).
        input_types.update(edges["path_inputs"])
        # A Merge-fed argument rides as its to_key() JSON too
        # (scidb.provenance.graph.parse_merge_spec reads it back).
        input_types.update(edges.get("merges", {}))
        # {param: PathOutput name}: which named figure (scidb.model.figure_identity).
        path_outputs = dict(names_by_inv.get(inv_id) or {})
        # The call-site fields through the ONE backward mapping, and the call
        # id from them. Three readers each building their own is how the
        # trace-tree reader drifted (2026-12-08).
        site_cfg = call_site_cfg(
            edges,
            as_table=as_table,
            distribute=distribute,
            across_variants=across_variants,
            path_outputs=path_outputs,
        )
        site_call_id = config_call_id(fn_name, site_cfg)
        # {param: [glue node name, ...]} over every head, for the group key
        # and the report.
        glue_names = {p: list(names) for p, (_h, names) in site_cfg["glue_chains"].items()}
        at = sorted(as_table) if as_table else []

        # NB: where= is NOT part of config-variant identity. A where= filter's
        # only effect on the computation is the surviving input set, already folded
        # into invocation_id; its where_clause string is display-only (§10 where=
        # redesign). So two for_each calls differing only by where= are the same
        # config variant here.

        for output_num, out_rid, out_type in outputs_by_inv.get(inv_id, ()):
            if output_type is not None and out_type != output_type:
                continue
            # `output_num` is NOT part of the key (2026-09-22). It names which
            # output OF THE INVOCATION a record is, and that only ever splits
            # things which are not different variants:
            #
            # * an ordinary multi-output call already differs by `out_type`,
            #   which IS in the key, so the number adds nothing;
            # * a `distribute` run numbers its SLICES, so one call became N
            #   variants — ~21,000 of them for one real loader, which is the
            #   literal answer a user got to "why does this variable have more
            #   variants than I expected";
            # * a batch loader sharing an invocation takes the next free slot
            #   on each re-run, so re-runs split too.
            #
            # One variant now holds its N records at N locations, which is
            # what `record_count` and `schema_ids` already say.
            gkey = (
                out_type,
                fn_name,
                tuple(sorted(input_types.items())),
                constants_identity_key(constants),
                tuple(sorted((k, tuple(v)) for k, v in glue_names.items())),
                constants_identity_key(site_cfg["glue_extras"]),
                tuple(at),
                distribute_option(distribute),
                tuple(pooled),
                tuple(sorted(path_outputs.items())),
            )
            if gkey not in groups:
                groups[gkey] = {
                    "function_name": fn_name,
                    "output_type": out_type,
                    "call_id": site_call_id,
                    "input_types": input_types,
                    "constants": constants,
                    # The run-option set this variant ran under. Already part of
                    # the group key above (``distribute``/``as_table`` are
                    # folded into invocation_id, so two runs differing only by a
                    # flag are two variants) — it was simply never reported, so
                    # `scidb variants` showed them as indistinguishable rows.
                    # `for_columns` is derived from the selectors right here
                    # rather than read from `_invocation.for_columns`: one
                    # source of truth (the selector), so the reported mode can
                    # never disagree with the selection it describes, and a
                    # record written before the column existed still reports
                    # correctly.
                    "run_options": run_options_label(
                        distribute,
                        at,
                        sorted(
                            p
                            for p, s in selectors.items()
                            if isinstance(s, dict) and s.get("iterate")
                        ),
                        pooled,
                    ),
                    "across_variants": pooled,
                    # The same options as values, not a label: the GUI stores
                    # them on a node it adopts from this history, so a re-run
                    # from the canvas (even after a clear-data) is this call.
                    "distribute": distribute_option(distribute),
                    "as_table": list(at),
                    # {param: [glue node name, ...]} — the reshaping this call
                    # site interposed on its inputs. Part of the variant so a
                    # GUI target derived from history re-runs WITH its glue.
                    "glue_chains": glue_names,
                    # {param: {glue: {argument: value}}}: the glue's constant
                    # extra inputs, by value — call-site identity, like
                    # `constants`, so two values are two variants.
                    "glue_extras": site_cfg["glue_extras"],
                    "selectors": selectors,
                    # {argument: declared Parameter name} for constants whose
                    # run recorded one; absent = the argument name. Not in the
                    # group key: the name is what the canvas calls a value,
                    # never what makes two variants different.
                    "parameter_names": parameter_names,
                    # {argument: declared PathInput name} where recorded.
                    # Like parameter_names, not in the group key.
                    "path_input_names": path_input_names,
                    # {param: PathOutput name} — identity (call id, wiring id).
                    "path_outputs": path_outputs,
                    "output_num": output_num,
                    # The source that produced this variant. Reported so a
                    # reader can tell two variants apart when NOTHING else
                    # distinguishes them — a body edit re-run at the same
                    # constants under the same options.
                    "function_hash": fn_hash,
                }
                group_records[gkey] = set()
            else:
                # The LOWEST slot, so the reported number is deterministic
                # rather than row-order dependent. For the only case where it
                # still means something — a multi-output call, where each
                # `out_type` is its own group — that is the type's own slot.
                prev = groups[gkey].get("output_num")
                if output_num is not None and (prev is None or output_num < prev):
                    groups[gkey]["output_num"] = output_num
            group_records[gkey].add(out_rid)
            # The step names of the runs that produced this variant
            # (for_each(step=...), `_run_step`). Reported, never identity.
            for _step in steps_by_inv.get(inv_id, ()):
                if _step not in groups[gkey].setdefault("steps", []):
                    groups[gkey]["steps"].append(_step)

    _add("group", _t_group)

    _t = _time.perf_counter()
    annotated = _annotate_variants(duck, groups, group_records)
    _add("annotate", _t)
    timings["total"] = _time.perf_counter() - _t_all
    Log.timings(
        "pipeline_variants",
        timings,
        extra=f"{len(inv_rows)} invocation(s) -> {len(annotated)} variant(s)",
    )
    if include_history:
        return annotated
    live = [v for v in annotated if v["live_record_count"] > 0]
    if len(live) != len(annotated):
        Log.debug(
            f"pipeline_variants: {len(annotated) - len(live)} history-only variant(s) "
            f"left out of {len(annotated)} (include_history=False)"
        )
    return live


def run_steps_by_invocation(duck) -> dict[str, list[str]]:
    """``{invocation_id: [step name, ...]}``: the step names
    (``for_each(step=...)``, ``_run_step``) of every run that produced each
    invocation, oldest run first. One query. Empty on a database with no
    named runs."""
    if not duck.table_exists("_run_step"):
        return {}
    out: dict[str, list[str]] = {}
    for inv_id, step in duck.fetchall(
        "SELECT ri.invocation_id, rs.step FROM _run_invocation ri "
        "JOIN _run_step rs ON rs.run_id = ri.run_id "
        "JOIN _run r ON r.run_id = ri.run_id ORDER BY r.timestamp"
    ):
        steps = out.setdefault(inv_id, [])
        if step not in steps:
            steps.append(step)
    return out


def recorded_output_orders(duck, function_names) -> dict[str, list[list[str]]]:
    """``{function_name: [[output type, ...], ...]}``: each distinct
    ``outputs=`` order its runs recorded (``_run_outputs``), NEWEST run first.

    THE reader of output order. A function node's output handles, the canvas
    run and the MATLAB command take the order from here (via the GUI's
    ``domain.output_order``), never from ``_invocation_output.output_num``,
    which is a slot, not a position (slots append across runs; a distributed
    run's slot is the slice index). A function with no recorded order (runs
    from before 2026-10-28, or none) is absent: an unknown order, not
    alphabetical. One query.
    """
    names = sorted({str(n) for n in (function_names or []) if n})
    if not names or not duck.table_exists("_run_outputs"):
        return {}
    ph = ", ".join(["?"] * len(names))
    out: dict[str, list[list[str]]] = {}
    for fn, outputs in duck.fetchall(
        "SELECT r.function_name, ro.outputs FROM _run_outputs ro "
        f"JOIN _run r ON r.run_id = ro.run_id WHERE r.function_name IN ({ph}) "
        "ORDER BY r.timestamp DESC, r.run_id DESC",
        names,
    ):
        order = [str(t) for t in (outputs or [])]
        seen = out.setdefault(fn, [])
        if order and order not in seen:
            seen.append(order)
    return out


def recorded_output_params(duck, function_names) -> dict[str, dict[str, str]]:
    """``{function_name: {signature output name: output type}}``: which
    variable each NAMED MATLAB output saved to, from the runs that recorded
    their signature names (``_run_outputs.output_params``), newest run first
    per name.

    By NAME, never by position: a signature edited from ``[time, force]`` to
    ``[force, time]`` after a run still maps ``force`` to the variable
    ``force`` saved to. A run whose names and outputs differ in count (a
    for_columns split writes N variables from one output) maps nothing.
    Python functions record no names and are absent. One query.
    """
    names = sorted({str(n) for n in (function_names or []) if n})
    if not names or not duck.table_exists("_run_outputs"):
        return {}
    ph = ", ".join(["?"] * len(names))
    out: dict[str, dict[str, str]] = {}
    for fn, outputs, params in duck.fetchall(
        "SELECT r.function_name, ro.outputs, ro.output_params FROM _run_outputs ro "
        f"JOIN _run r ON r.run_id = ro.run_id WHERE r.function_name IN ({ph}) "
        "AND ro.output_params IS NOT NULL "
        "ORDER BY r.timestamp DESC, r.run_id DESC",
        names,
    ):
        outputs, params = list(outputs or []), list(params or [])
        if not params or len(params) != len(outputs):
            continue
        mapping = out.setdefault(fn, {})
        for p, t in zip(params, outputs, strict=True):
            mapping.setdefault(str(p), str(t))
    return out


def _annotate_variants(duck, groups: dict, group_records: dict) -> list[dict]:
    """Add chronology, locations and the load-path verdict to each variant.

    Three things `scidb variants` could not say before 2026-09-22, and each is
    a question a user actually asks of a database that has grown more variants
    than they expected:

    * ``first_saved`` / ``last_saved`` — *when*, so the list can be read in
      the order things happened rather than in hash order;
    * ``schema_ids`` — *where*, so "450 records" becomes "450 locations over
      subject x session x speed x trial";
    * ``current`` — **whether a load would use these records at all.** This is
      the one that makes the view a diagnostic rather than a description. Two
      variants that look equally alive are the shape of the 2026-09-22 bug,
      where node state counted records the load path had already dropped.

    Batched deliberately: one query for the save log, one for the schema ids,
    one supersession pass over every record at once. The per-record shape of
    this is an N+1 on a canvas path (``project_batched_provenance_hot_paths``).
    """
    all_rids = sorted({rid for rids in group_records.values() for rid in rids})
    stamps: dict = {}
    schema_of: dict = {}
    if all_rids:
        for rid, ts in _chunked_in(
            duck,
            "SELECT record_id, MAX(timestamp) FROM _record_save "
            "WHERE record_id IN ({ph}) GROUP BY record_id",
            all_rids,
        ):
            stamps[rid] = ts
        for rid, sid in _chunked_in(
            duck,
            "SELECT record_id, schema_id FROM _record WHERE record_id IN ({ph})",
            all_rids,
        ):
            schema_of[rid] = sid
    superseded = run_option_superseded_records(duck, all_rids) if all_rids else set()
    # Which records are LIVE: THE rule, `scidb_current_record() WHERE
    # is_current` (current_record_ids). It starts from save events, so a
    # record whose data a delete or a clear removed is absent, and it applies
    # every supersession rule, not the run-option one alone.
    from scidb.model.log import Log

    types = sorted({info["output_type"] for info in groups.values()})
    is_current_at = _VERDICT_COLUMNS.index("is_current")
    live_ids = (
        {row[0] for row in _current_record_rows(duck, types) if row[is_current_at]}
        if types
        else set()
    )
    history_only = []

    out = []
    for gkey, info in groups.items():
        rids = group_records[gkey]
        times = sorted(t for t in (stamps.get(r) for r in rids) if t is not None)
        live = rids - superseded
        # `current` below stays the run-option verdict alone (`scidb
        # variants` words it "SUPERSEDED (an older run-option set)").
        live_now = rids & live_ids
        if not live_now:
            history_only.append(f"{info['function_name']}/{info['call_id']}->{info['output_type']}")
        out.append(
            {
                **info,
                "record_count": len(rids),
                "first_saved": times[0] if times else None,
                "last_saved": times[-1] if times else None,
                "schema_ids": sorted(
                    {s for s in (schema_of.get(r) for r in rids) if s is not None}
                ),
                # A variant is current when a `latest` load would still return
                # its records. Partial is possible and is worth seeing rather
                # than rounding away: a run-option flip supersedes per
                # function, globally, so a variant can lose some locations and
                # keep others.
                "current": len(live) == len(rids),
                "current_record_count": len(live),
                # How many of its records a reader of the LIVE database sees.
                # 0 = history only: kept and auditable, not drawn as a canvas
                # variant row (graph_builder.is_live_row, 2026-12-17).
                "live_record_count": len(live_now),
            }
        )
    if history_only:
        Log.debug(
            f"pipeline_variants: {len(history_only)} of {len(out)} variant(s) are "
            f"history only (no record of theirs is current: deleted, cleared or "
            f"superseded; docs/claude/live-vs-history.md), e.g. "
            f"{sorted(history_only)[:5]}"
        )
    return out


#: The variant key of a record with no producing invocation (a raw save). All
#: raw records at one location are one variant: the newest wins.
RAW_VARIANT = ("__raw__",)


# ---------------------------------------------------------------------------
# "Which result is current?": THE rule, as SQL the database owns (plan B3,
# docs/claude/duckdb-owned-state.md item 3). Three table macros, created by
# ``scidb.store.tables.ensure_macros`` beside ``graph.provenance_macros`` (TEMP
# copies on a read-only connection), so MATLAB and a plain SQL client read the
# same answer ``load``, node state and the location picker get:
#
#   SELECT * FROM scidb_current_record() WHERE is_current
#
# Python never restates the rule: :func:`current_record_ids`,
# :func:`current_records_by_schema_batch`, :func:`latest_at_location_batch`,
# :func:`variant_keys_batch`, :func:`run_option_superseded_records` and
# :func:`current_run_options` all read these macros. No materialized views in
# DuckDB 2.0, and a trigger-kept cache would update its own rows (plan D1), so
# it is computed on read.
# ---------------------------------------------------------------------------
#: ``FROM scidb_current_run_options()``: per (function, OUTPUT variable) the
#: run-option set it was most recently run under (:func:`current_run_options`).
#: One row per key scope the function ran in: a run in ``task = STS`` says
#: nothing about ``task = 6MWT``.
CURRENT_RUN_OPTIONS_MACRO = "scidb_current_run_options"
#: ``FROM scidb_run_option_stale(types := [...], record_ids := [...])``: each
#: record's direct run-option verdict, ``stale`` when a newer run that could
#: reach its location used other options.
RUN_OPTION_STALE_MACRO = "scidb_run_option_stale"
#: ``FROM scidb_record_variant(types := [...], record_ids := [...])``: each
#: record's variant key and its per-record supersession facts.
RECORD_VARIANT_MACRO = "scidb_record_variant"
#: ``FROM scidb_current_record(types := [...], include_excluded := false)``:
#: every saved record with ``is_current`` and, when not, ``superseded_by``.
CURRENT_RECORD_MACRO = "scidb_current_record"

#: ``superseded_by`` values, in the order the rule applies them.
SUPERSEDED_FAMILY = "run_options_family"
SUPERSEDED_RUN_OPTIONS = "run_options"
SUPERSEDED_RENAMED = "renamed"
SUPERSEDED_HAND_SAVE = "hand_save"
SUPERSEDED_NEWER = "newer_version"

#: The identity of an invocation's run-option set, as one string. Equal
#: exactly when :func:`run_options_label` is equal (each list sorted, an
#: empty list and NULL alike, ``distribute`` through ``scidb_invocation()``),
#: but it is a KEY, not the label: the label stays spelled once, in Python.
_RUN_OPTIONS_KEY_SQL = (
    "concat('distribute=', COALESCE(inv.distribute, 'false'), "
    "'; as_table=', array_to_string(list_sort(COALESCE(inv.as_table, []::VARCHAR[])), ','), "
    "'; for_columns=', array_to_string(list_sort(COALESCE(inv.for_columns, []::VARCHAR[])), ','), "
    "'; across_variants=', "
    "array_to_string(list_sort(COALESCE(inv.across_variants, []::VARCHAR[])), ','), "
    "'; level=', CASE WHEN inv.iteration_level IS NULL THEN '-' "
    "ELSE '[' || array_to_string(list_sort(inv.iteration_level), '/') || ']' END)"
)


#: ``(run_id, scope)`` per run that had a key scope, the scope as one string:
#: what ``scidb_current_run_options()`` groups by.
_SCOPED_RUNS_SQL = """
    SELECT run_id, string_agg("key" || '=' || array_to_string("values", ','), ';'
                              ORDER BY "key") AS scope
    FROM _run_scope GROUP BY run_id
"""


def _lit(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def current_record_macros() -> tuple[tuple[str, str, str], ...]:
    """``((name, parameters, body), ...)`` for the "which result is current"
    macros, in creation order; ``ensure_macros`` runs ``CREATE MACRO
    name(parameters) AS TABLE body``."""
    from scidb.provenance.graph import (
        EDGE_CONSTANT,
        EDGE_CONSTANT_GLUE,
        EDGE_SELECTION,
        EDGE_VARIABLE,
        INVOCATION_MACRO,
        LINEAGE_EDGE_MACRO,
    )
    from scidb.model.figure_identity import FIGURE_TYPE_PREFIX

    save = _lit(SAVE_FUNCTION_NAME)
    non_variable = "(" + ", ".join(_lit(t) for t in NON_VARIABLE_INPUT_TYPES) + ")"

    # Per (function, output variable, key scope): the option set whose outputs
    # were saved most recently by a run in that scope ('' = no scope). Ties
    # break on the key, so the answer never flaps. An invocation belongs to
    # the scope of its newest run.
    run_options = f"""
        WITH scoped AS ({_SCOPED_RUNS_SQL}),
        inv_scope AS (
            -- Only invocations some scoped run produced: the rest have none.
            SELECT ri.invocation_id, scoped.scope, ri.run_id
            FROM _run_invocation ri
            JOIN _run r ON r.run_id = ri.run_id
            LEFT JOIN scoped ON scoped.run_id = ri.run_id
            WHERE ri.invocation_id IN (
                SELECT invocation_id FROM _run_invocation
                WHERE run_id IN (SELECT run_id FROM _run_scope))
            QUALIFY row_number() OVER (
                PARTITION BY ri.invocation_id ORDER BY r.timestamp DESC, ri.run_id DESC) = 1
        ),
        per_set AS (
            SELECT inv.function_name, orec.type AS output_type,
                   COALESCE(isc.scope, '') AS scope,
                   {_RUN_OPTIONS_KEY_SQL} AS run_options_key,
                   any_value(inv.distribute) AS distribute,
                   any_value(inv.as_table) AS as_table,
                   any_value(inv.for_columns) AS for_columns,
                   any_value(inv.across_variants) AS across_variants,
                   any_value(inv.iteration_level) AS iteration_level,
                   max(rs.timestamp) AS last_saved,
                   -- Any run of this scope: its _run_scope rows say the values.
                   any_value(isc.run_id) AS scope_run_id
            FROM {INVOCATION_MACRO}() inv
            JOIN _invocation_output io ON io.invocation_id = inv.invocation_id
            JOIN _record orec ON orec.record_id = io.output_record_id
            JOIN _record_save rs ON rs.record_id = io.output_record_id
            LEFT JOIN inv_scope isc ON isc.invocation_id = inv.invocation_id
            WHERE inv.function_name <> {save}
            GROUP BY ALL
        )
        SELECT *,
               -- Has it run more than one way at all? If not, nothing is stale.
               min(run_options_key) OVER fn_out <> max(run_options_key) OVER fn_out AS contested
        FROM per_set
        WINDOW fn_out AS (PARTITION BY function_name, output_type)
        QUALIFY row_number() OVER (
            PARTITION BY function_name, output_type, scope
            ORDER BY last_saved DESC, run_options_key DESC) = 1
    """

    # THE run-option rule, per record: built under another option set than the
    # newest one whose run could reach the record's location. A scope reaches
    # a location unless the location names a scoped key with another value
    # (key_scope.matches); no scope reaches everywhere.
    run_option_stale = f"""
        WITH cur AS (
            SELECT * FROM {CURRENT_RUN_OPTIONS_MACRO}() WHERE contested
        ),
        asked AS (
            SELECT r.record_id, r.type, r.schema_id FROM _record r
            WHERE r.type IN (SELECT output_type FROM cur)
              AND (types IS NULL OR list_contains(types, r.type))
              AND (record_ids IS NULL OR r.record_id IN (SELECT unnest(record_ids)))
        ),
        mine AS (
            SELECT r.record_id, r.type, r.schema_id, inv.function_name,
                   {_RUN_OPTIONS_KEY_SQL} AS run_options_key
            FROM asked r
            JOIN (SELECT io.output_record_id, min(io.invocation_id) AS invocation_id
                  FROM _invocation_output io
                  WHERE io.output_record_id IN (SELECT record_id FROM asked)
                  GROUP BY io.output_record_id) prod
                 ON prod.output_record_id = r.record_id
            JOIN {INVOCATION_MACRO}() inv ON inv.invocation_id = prod.invocation_id
        ),
        scope_key AS (
            SELECT DISTINCT cur.scope, s."key" AS k, s."values" AS vals
            FROM cur JOIN _run_scope s ON s.run_id = cur.scope_run_id
            WHERE cur.scope <> ''
        ),
        location AS (
            SELECT schema_id, to_json(sch) AS named FROM _schema sch
            WHERE EXISTS (SELECT 1 FROM scope_key)
        ),
        unreached AS (
            SELECT DISTINCT sk.scope, l.schema_id
            FROM scope_key sk CROSS JOIN location l
            WHERE COALESCE(l.named ->> sk.k, '') <> ''
              AND NOT list_contains(sk.vals, l.named ->> sk.k)
        )
        SELECT m.record_id, m.function_name, m.type,
               cur.run_options_key <> m.run_options_key AS stale,
               cur.scope AS judged_by_scope
        FROM mine m
        JOIN cur ON cur.function_name = m.function_name AND cur.output_type = m.type
        LEFT JOIN unreached u ON u.scope = cur.scope AND u.schema_id = m.schema_id
        WHERE u.scope IS NULL
        QUALIFY row_number() OVER (
            PARTITION BY m.record_id
            ORDER BY cur.last_saved DESC, cur.run_options_key DESC) = 1
    """

    # Each record's variant key (see variant_keys_batch for what is in it and
    # why) plus the two per-record rules: the global run-option rule and the
    # renamed-function rule. Constants accumulate over the whole upstream
    # closure (scidb_lineage_edge()'s variable edges from each record's
    # producing invocation, the lowest id: producing_invocation_batch); UNION,
    # so a cycle ends by itself.
    record_variant = f"""
        WITH RECURSIVE
        seed AS (
            SELECT r.record_id, r.type FROM _record r
            WHERE (types IS NULL OR list_contains(types, r.type))
              AND (record_ids IS NULL OR r.record_id IN (SELECT unnest(record_ids)))
        ),
        prod AS (
            SELECT output_record_id AS record_id, min(invocation_id) AS invocation_id
            FROM _invocation_output GROUP BY output_record_id
        ),
        anc(seed, record_id) AS (
            SELECT record_id, record_id FROM seed
            UNION
            SELECT anc.seed, e.input_record_id
            FROM anc
            JOIN prod ON prod.record_id = anc.record_id
            JOIN {LINEAGE_EDGE_MACRO}() e ON e.invocation_id = prod.invocation_id
            WHERE e.kind = {_lit(EDGE_VARIABLE)}
        ),
        glue_value AS (
            -- A Parameter-fed glue record's RAW constant (glue_source_batch:
            -- the lowest input record wins; NULL unless it is a constant).
            SELECT io.output_record_id AS record_id,
                   first(CASE WHEN src.type = {_lit(CONSTANT_TYPE)} THEN c.value_repr END
                         ORDER BY ii.input_record_id) AS value_repr
            FROM _invocation_output io
            JOIN _record vr ON vr.record_id = io.output_record_id
                           AND vr.type = {_lit(CONSTANT_GLUE_TYPE)}
            JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id
            LEFT JOIN _record src ON src.record_id = ii.input_record_id
            LEFT JOIN _constant_current c ON c.record_id = ii.input_record_id
            GROUP BY io.output_record_id
        ),
        inv_const AS (
            -- One "fn.param=value" per constant an invocation consumed, namespaced
            -- by the consuming function. A missing value reads as None.
            SELECT e.invocation_id,
                   i.function_name || '.' || e.param_name || '=' || COALESCE(
                       CASE WHEN e.kind = {_lit(EDGE_CONSTANT_GLUE)} THEN g.value_repr
                            ELSE e.value_repr END, 'None') AS pair
            FROM {LINEAGE_EDGE_MACRO}() e
            JOIN _invocation i ON i.invocation_id = e.invocation_id
            LEFT JOIN glue_value g ON g.record_id = e.input_record_id
            WHERE e.kind IN ({_lit(EDGE_CONSTANT)}, {_lit(EDGE_SELECTION)},
                             {_lit(EDGE_CONSTANT_GLUE)})
        ),
        branch AS (
            SELECT anc.seed AS record_id, list_sort(list(DISTINCT ic.pair)) AS pairs
            FROM anc
            JOIN prod ON prod.record_id = anc.record_id
            JOIN inv_const ic ON ic.invocation_id = prod.invocation_id
            GROUP BY anc.seed
        ),
        consumed AS (
            -- The consumed input locations; a pooled input (_invocation_pooled)
            -- counts by param and type only. Over every producing invocation.
            SELECT io.output_record_id AS record_id,
                   list_sort(list(DISTINCT r.schema_id)
                             FILTER (WHERE p.param_name IS NULL)) AS locations,
                   list_sort(list(DISTINCT ii.param_name || ':' || r.type)
                             FILTER (WHERE p.param_name IS NOT NULL)) AS pooled,
                   -- Which variable fed which argument: part of a FIGURE's
                   -- variant (scidb.model.figure_identity), never a variable's.
                   list_sort(list(DISTINCT ii.param_name || '=' || r.type)
                             FILTER (WHERE starts_with(seed.type, {_lit(FIGURE_TYPE_PREFIX)})))
                       AS figure_inputs
            FROM seed
            JOIN _invocation_output io ON io.output_record_id = seed.record_id
            JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id
            JOIN _record r ON r.record_id = ii.input_record_id
            LEFT JOIN _invocation_pooled p ON p.invocation_id = ii.invocation_id
                                          AND p.param_name = ii.param_name
            WHERE r.type NOT IN {non_variable} AND r.schema_id IS NOT NULL
            GROUP BY io.output_record_id
        ),
        path_out AS (
            SELECT invocation_id, list_sort(list(param_name || '=' || name)) AS names
            FROM _invocation_path_output GROUP BY invocation_id
        ),
        renamed AS (
            SELECT old_name, max(renamed_at) AS renamed_at
            FROM _function_rename GROUP BY old_name
        ),
        saved AS (
            SELECT rs.record_id, max(rs.timestamp) AS saved_at
            FROM _record_save rs JOIN seed ON seed.record_id = rs.record_id
            GROUP BY rs.record_id
        ),
        v AS (
            SELECT s.record_id, s.type, prod.invocation_id, inv.function_name,
                   CASE WHEN prod.invocation_id IS NOT NULL
                        THEN {_RUN_OPTIONS_KEY_SQL} END AS run_options_key,
                   COALESCE(array_to_string(b.pairs, ', '), '') AS branch_signature,
                   list_concat(
                       COALESCE(CAST(c.locations AS VARCHAR[]),
                                []::VARCHAR[]),
                       COALESCE(c.pooled, []::VARCHAR[])) AS consumed,
                   po.names AS path_outputs,
                   c.figure_inputs,
                   (prod.invocation_id IS NULL OR inv.function_name = {save}) AS hand_save,
                   COALESCE(ros.stale, false) AS run_option_stale,
                   COALESCE(COALESCE(sv.saved_at, '') <= rn.renamed_at, false) AS renamed_stale
            FROM seed s
            LEFT JOIN prod ON prod.record_id = s.record_id
            LEFT JOIN {INVOCATION_MACRO}() inv ON inv.invocation_id = prod.invocation_id
            LEFT JOIN branch b ON b.record_id = s.record_id
            LEFT JOIN consumed c ON c.record_id = s.record_id
            LEFT JOIN path_out po ON po.invocation_id = prod.invocation_id
            LEFT JOIN {RUN_OPTION_STALE_MACRO}(types := types, record_ids := record_ids) ros
                   ON ros.record_id = s.record_id
            LEFT JOIN renamed rn ON rn.old_name = inv.function_name
            LEFT JOIN saved sv ON sv.record_id = s.record_id
        )
        SELECT v.*,
               CASE WHEN invocation_id IS NULL THEN {_lit(RAW_VARIANT[0])}
                    ELSE concat_ws(' | ', function_name, '{{' || branch_signature || '}}',
                                   '[' || array_to_string(consumed, ', ') || ']',
                                   array_to_string(path_outputs, ', '),
                                   array_to_string(figure_inputs, ', '))
               END AS variant_key
        FROM v
    """

    # The rule over every SAVED record (a record whose data was deleted has no
    # save event: scidb.store.deleted_records), each at its newest save; an
    # excluded record (scidb.store.record_exclusion) only when asked for.
    newest_first = "ORDER BY timestamp DESC, record_id DESC"
    current_record = f"""
        WITH cand AS (
            SELECT r.record_id, r.schema_id, max(rs.timestamp) AS timestamp
            FROM _record_save rs JOIN _record r ON r.record_id = rs.record_id
            WHERE (types IS NULL OR list_contains(types, r.type))
              AND (include_excluded OR {not_excluded_sql("r")})
            GROUP BY r.record_id, r.schema_id
        ),
        v AS (
            SELECT rv.*, cand.schema_id, cand.timestamp
            FROM cand JOIN {RECORD_VARIANT_MACRO}(types := types) rv
                 ON rv.record_id = cand.record_id
        ),
        ruled AS (
            SELECT v.*,
                CASE
                    -- 1. Run-option families: within one variant at one location,
                    --    only the option set holding the newest record survives.
                    WHEN run_options_key IS DISTINCT FROM first_value(run_options_key) OVER (
                        PARTITION BY type, schema_id, variant_key {newest_first})
                        THEN {_lit(SUPERSEDED_FAMILY)}
                    -- 2. The global run-option rule, 3. renamed functions.
                    WHEN run_option_stale THEN {_lit(SUPERSEDED_RUN_OPTIONS)}
                    WHEN renamed_stale THEN {_lit(SUPERSEDED_RENAMED)}
                    -- 4. Hand saves replace every other variant saved before them.
                    WHEN NOT hand_save AND timestamp < max(timestamp) FILTER (WHERE hand_save)
                        OVER (PARTITION BY type, schema_id)
                        THEN {_lit(SUPERSEDED_HAND_SAVE)}
                END AS rule
            FROM v
        ),
        ranked AS (
            SELECT ruled.*, row_number() OVER (
                PARTITION BY type, schema_id, variant_key, rule IS NULL {newest_first}) AS rn
            FROM ruled
        )
        SELECT record_id, type, schema_id, timestamp, invocation_id, function_name,
               variant_key, branch_signature, consumed, path_outputs, figure_inputs,
               run_options_key, hand_save, (rule IS NULL AND rn = 1) AS is_current,
               CASE WHEN rule IS NOT NULL THEN rule
                    WHEN rn > 1 THEN {_lit(SUPERSEDED_NEWER)} END AS superseded_by
        FROM ranked
    """
    return (
        (CURRENT_RUN_OPTIONS_MACRO, "", run_options),
        (RUN_OPTION_STALE_MACRO, "types := NULL, record_ids := NULL", run_option_stale),
        (RECORD_VARIANT_MACRO, "types := NULL, record_ids := NULL", record_variant),
        (CURRENT_RECORD_MACRO, "types := NULL, include_excluded := false", current_record),
    )


#: The columns every in-process reader of ``scidb_current_record()`` takes,
#: in this order (``_current_record_rows``).
_VERDICT_COLUMNS = (
    "record_id", "type", "schema_id", "variant_key", "invocation_id", "function_name",
    "branch_signature", "consumed", "path_outputs", "figure_inputs", "is_current",
    "superseded_by",
)

#: The open :func:`current_record_snapshot`, if any, in this context.
_SNAPSHOT: ContextVar["dict | None"] = ContextVar("scidb_current_record_snapshot", default=None)


@contextmanager
def current_record_snapshot(duck):
    """Within this block, readers of ``scidb_current_record()`` on *duck*
    share ONE read of it over every type, each taking its own types.

    Why: the macro has a large fixed cost per call whatever the data size
    (on 2026-12-08, 4 records: ~half planning, join ordering alone 14 ms; on
    the user's database ~80–140 ms a call), and one canvas build called it
    once per variable per reader (node state, variant cards, location
    picker). Filtering the all-types read by type is the same answer as
    passing ``types``: every rule partitions by type first, and the
    run-option rule is global either way
    (``test_current_record_snapshot.py`` pins it).

    The rule stays the macro's; this only shares a read of it. A write
    through *duck* inside the block (``DuckConnection.write_count``) makes
    the next reader read again. ``include_excluded`` readers always read
    their own. Nested blocks share the outer one. A ``ContextVar``: another
    thread's readers are never served from it.

    The block also shares the other answers every step of a build asks for
    again (:func:`_shared_read`), and never sends DuckDB an exact repeat
    (``sciduckdb.read_memo``).
    """
    if _SNAPSHOT.get() is not None or not isinstance(getattr(duck, "write_count", None), int):
        yield
        return
    snap = {"duck": duck, "by_type": None, "writes": None, "reads": 0, "served": 0,
            "read_ms": 0.0, "shared": {}, "shared_at": None, "tally": {}}
    token = _SNAPSHOT.set(snap)
    try:
        with remember_reads(duck):
            yield
    finally:
        _SNAPSHOT.reset(token)
        logger.debug(
            "[current_record] snapshot served %d reader call(s) from %d read(s) in %.1f ms",
            snap["served"], snap["reads"], snap["read_ms"],
        )
        if snap["tally"]:
            logger.info(
                "[shared_read] %s",
                "; ".join(
                    f"{name}: {asked} ask(s), {read} read(s) in {ms:.0f} ms"
                    for name, (asked, read, ms) in sorted(snap["tally"].items())
                ),
            )


def _shared_read(duck, name: str, key, read):
    """``read()``, or the answer an earlier ``(name, key)`` ask got inside the
    open :func:`current_record_snapshot`. Outside one, always ``read()``.

    Why: a canvas build checks each step on its own, and each check asked the
    whole-project questions again. On 2026-12-21 (28 steps) "which Parameter
    values are no longer in use" was read about 100 times, and the default
    records of ``LoadedGAITRite`` seven times
    (``.claude/plan-get-pipeline-pileup.md``, 3b).

    An answer is reused only while everything it was read from is unchanged:
    the database (``write_count``), the declared Parameters and the canvas
    facts. Any change drops them all. The answer is handed out as is, so
    callers must not change it.
    """
    snap = _SNAPSHOT.get()
    if snap is None or snap["duck"] is not duck:
        return read()
    from scidb.project.entities import declared_parameters
    from scidb.store import canvas_facts

    def now() -> tuple:
        declared = {n: [repr(v) for v in p.values] for n, p in declared_parameters().items()}
        return duck.write_count, declared, canvas_facts.current()

    at = now()
    if snap["shared_at"] != at:
        if snap["shared"]:
            logger.debug("[shared_read] %d answer(s) dropped: something changed", len(snap["shared"]))
        snap.update(shared={}, shared_at=at)
    tally = snap["tally"].setdefault(name, [0, 0, 0.0])
    tally[0] += 1
    if (name, key) in snap["shared"]:
        return snap["shared"][name, key]
    started = time.perf_counter()
    answer = read()
    tally[1] += 1
    tally[2] += (time.perf_counter() - started) * 1000
    if now() == at and snap["shared_at"] == at:  # nothing changed while reading
        snap["shared"][name, key] = answer
    return answer


def _current_record_rows(duck, types, *, include_excluded: bool = False) -> list:
    """``scidb_current_record()`` rows (:data:`_VERDICT_COLUMNS`) for *types*,
    from the open :func:`current_record_snapshot` when there is one."""
    snap = _SNAPSHOT.get()
    if snap is None or include_excluded or snap["duck"] is not duck:
        return duck.fetchall(
            f"SELECT {', '.join(_VERDICT_COLUMNS)} "
            f"FROM {CURRENT_RECORD_MACRO}(types := ?::VARCHAR[], include_excluded := ?)",
            [list(types), bool(include_excluded)],
        )
    if snap["by_type"] is None or snap["writes"] != duck.write_count:
        started = time.perf_counter()
        why = "first read" if snap["by_type"] is None else "re-read after a write"
        by_type: dict = {}
        for row in duck.fetchall(
            f"SELECT {', '.join(_VERDICT_COLUMNS)} FROM {CURRENT_RECORD_MACRO}()"
        ):
            by_type.setdefault(row[1], []).append(row)
        took = (time.perf_counter() - started) * 1000
        snap.update(by_type=by_type, writes=duck.write_count, reads=snap["reads"] + 1,
                    read_ms=snap["read_ms"] + took)
        logger.debug(
            "[current_record] snapshot %s: %d row(s) over %d type(s) in %.1f ms",
            why, sum(len(v) for v in by_type.values()), len(by_type), took,
        )
    snap["served"] += 1
    return [row for t in types for row in snap["by_type"].get(t, ())]


def _variant_key_tuple(row) -> tuple:
    """A ``scidb_record_variant()`` row's variant key as the Python tuple
    :func:`variant_keys_batch` returns. ``row`` is ``(invocation_id,
    function_name, branch_signature, consumed, path_outputs, figure_inputs)``."""
    inv_id, fn_name, signature, consumed, path_outputs, figure_inputs = row
    if inv_id is None:
        return RAW_VARIANT
    key = (fn_name, signature, tuple(consumed or ()))
    if path_outputs:
        key = key + (tuple(path_outputs),)
    if figure_inputs:
        key = key + (tuple(figure_inputs),)
    return key


def variant_keys_batch(duck, record_ids) -> dict:
    """THE variant of each record: ``{record_id: key}`` (P4, 2026-11-01), read
    from ``scidb_record_variant()`` (plan B3: the database owns the rule).

    Two records at one schema location of one variable are the SAME variant
    — one a newer version of the other — exactly when they share this key:

    * the producing function's recorded NAME;
    * the accumulated upstream constants, as one signature (``fn.param=value``
      pairs, each value its stored ``repr``) — a different constant anywhere
      upstream is a different variant;
    * the consumed input schema locations — the same output location computed
      from different input locations (``where=Side=='L'`` vs ``'R'``) is a
      different variant; a re-saved input at the SAME location is not. An
      input that pooled whatever its location held, with no ``where=``, counts
      by name and type only: added data is the same variant, just newer, and a
      selection's narrowing is in the branch params;
    * a named PathOutput (``figure_identity``): two instances never supersede
      each other. Appended only when present;
    * for a figure only (``figure_identity``), which variable fed which
      argument: one figure name plotting two variables is two figures. A data
      variable's records stay "newer version" when an input is swapped.

    Deliberately NOT in the key (decision 2026-11-01, "newer version"):

    * the function hash — an edited body re-run is a newer version of the same
      variant, so it supersedes at each location; old code stays reachable
      through ``Variant(code_version=...)`` (the display rule,
      :func:`variant_identity_batch`);
    * the run options — a record of an older ``distribute`` / ``as_table`` /
      ``across_variants`` set is superseded by the newer set
      (:func:`current_record_ids`), not kept beside it;
    * the input record ids — a changed upstream input is the same variant,
      just newer.

    Raw records (no producing invocation) are :data:`RAW_VARIANT`. Unknown ids
    are absent.

    Known edges where the SQL key is finer than the pre-B3 Python walk (it
    compared ``ast.literal_eval``-ed values and let a later ``fn.param`` on the
    walk overwrite an earlier one): two spellings of one value (``(1, 2)`` and
    ``[1, 2]``) and one function consuming one param with two values upstream
    each count as different variants here.
    """
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    rows = duck.fetchall(
        "SELECT record_id, invocation_id, function_name, branch_signature, consumed, "
        f"path_outputs, figure_inputs FROM {RECORD_VARIANT_MACRO}(record_ids := ?::VARCHAR[])",
        [ids],
    )
    return {row[0]: _variant_key_tuple(row[1:]) for row in rows}


def current_figure_inputs(duck, type_name: str) -> dict:
    """``{record_id: {argument: variable}}`` of the current figures recorded
    into the implicit type *type_name*: what each was drawn from, as
    ``scidb_current_record()`` states it (``figure_inputs``)."""
    columns = {c: i for i, c in enumerate(_VERDICT_COLUMNS)}
    return {
        row[columns["record_id"]]: dict(
            pair.split("=", 1) for pair in row[columns["figure_inputs"]] or ()
        )
        for row in _current_record_rows(duck, [type_name])
        if row[columns["is_current"]]
    }


def path_outputs_batch(duck, invocation_ids) -> dict:
    """``{invocation_id: {param: PathOutput name}}`` from
    ``_invocation_path_output`` -- THE backward reader of a call's named
    outputs (scidb.model.figure_identity). Invocations without one are absent."""
    ids = [i for i in dict.fromkeys(invocation_ids) if i]
    if not ids:
        return {}
    out: dict = {}
    for inv_id, param, name in _chunked_in(
        duck,
        "SELECT invocation_id, param_name, name FROM _invocation_path_output "
        "WHERE invocation_id IN ({ph})",
        ids,
    ):
        out.setdefault(inv_id, {})[param] = name
    return out


@dataclass(frozen=True)
class Replacement:
    """Results of one function put out of date by a later run with other run
    options (``scidb_run_option_stale``), as the log names them."""

    function: str
    output_type: str
    old_options: str
    new_options: str
    #: The newest run in the scope that replaced them, and that scope ("": none).
    run_id: str | None
    scope: str
    #: The key scopes the replaced results were saved in ("": none recorded).
    old_scopes: tuple
    record_ids: tuple
    places: int

    def __str__(self) -> str:
        within = f"within {self.scope}" if self.scope else "with no Within, so it reaches every place"
        return (
            f"{len(self.record_ids)} {self.output_type} result(s) at {self.places} place(s), saved by "
            f"{self.function} with [{self.old_options}], replaced by run {self.run_id} "
            f"with [{self.new_options}] {within}"
        )


def newly_replaced_by(duck, run_id: str) -> set:
    """The records run *run_id* itself put out of date (``scidb_run_option_stale``).

    Those it judges, in its own key scope, that were saved since that scope
    last ran with the same options: anything older was replaced back then, so
    a repeated run reports nothing, and switching the keys back and forth
    reports each switch."""
    stale = duck.fetchall(
        f"SELECT record_id, type, judged_by_scope FROM {RUN_OPTION_STALE_MACRO}("
        "types := (SELECT list(DISTINCT r.type) FROM _run_invocation ri "
        "          JOIN _invocation_output io USING (invocation_id) "
        "          JOIN _record r ON r.record_id = io.output_record_id WHERE ri.run_id = ?)) "
        "WHERE stale",
        [run_id],
    )
    if not stale:
        return set()
    earlier = duck.fetchall(
        f"WITH scoped AS ({_SCOPED_RUNS_SQL}), made AS ("
        "  SELECT ri.run_id, inv.function_name, o.type, COALESCE(s.scope, '') AS scope, "
        f"        {_RUN_OPTIONS_KEY_SQL} AS options, CAST(run.timestamp AS VARCHAR) AS at "
        "  FROM _run_invocation ri JOIN _run run ON run.run_id = ri.run_id "
        "  JOIN scidb_invocation() inv ON inv.invocation_id = ri.invocation_id "
        "  JOIN _invocation_output io ON io.invocation_id = ri.invocation_id "
        "  JOIN _record o ON o.record_id = io.output_record_id "
        "  LEFT JOIN scoped s ON s.run_id = ri.run_id "
        "  WHERE inv.function_name IN (SELECT function_name FROM _run WHERE run_id = ?)) "
        "SELECT me.type, me.scope, max(prev.at) FROM made me LEFT JOIN made prev "
        "  ON prev.run_id <> me.run_id AND prev.type = me.type AND prev.scope = me.scope "
        " AND prev.options = me.options "
        "WHERE me.run_id = ? GROUP BY ALL",
        [run_id, run_id],
    )
    since = {(out_type, scope): at or "" for out_type, scope, at in earlier}
    saved = dict(
        duck.fetchall(
            "SELECT record_id, CAST(max(timestamp) AS VARCHAR) FROM _record_save "
            "WHERE record_id IN (SELECT unnest(?::VARCHAR[])) GROUP BY record_id",
            [[r[0] for r in stale]],
        )
    )
    return {
        rid for rid, out_type, scope in stale
        if (out_type, scope) in since and saved.get(rid, "") > since[(out_type, scope)]
    }


def replaced_elsewhere(duck, run_id: str, record_ids) -> "dict[str, tuple[list[str], list[str]]]":
    """``{key: (values run *run_id* saved at, values it did not)}`` for each
    schema key where some of *record_ids*, which the run put out of date, sit
    at a value it saved nothing at: ``{"task": (["STS"], ["6MWT"])}``."""
    keys = [
        c for (c,) in duck.fetchall(
            "SELECT column_name FROM duckdb_columns() WHERE table_name = '_schema'"
        ) if c != "schema_id"
    ]
    if not keys or not record_ids:
        return {}

    def values(where: str, params: list) -> dict[str, set]:
        cols = ", ".join(f'list(DISTINCT CAST(s."{k}" AS VARCHAR))' for k in keys)
        row = duck.fetchall(
            f"SELECT {cols} FROM _record r JOIN _schema s ON s.schema_id = r.schema_id WHERE {where}",  # noqa: S608
            params,
        )[0]
        return {k: {v for v in found or [] if v is not None} for k, found in zip(keys, row)}

    here = values(
        "r.record_id IN (SELECT io.output_record_id FROM _run_invocation ri "
        "JOIN _invocation_output io USING (invocation_id) WHERE ri.run_id = ?)", [run_id],
    )
    there = values("r.record_id IN (SELECT unnest(?::VARCHAR[]))", [sorted(record_ids)])
    return {
        k: (sorted(here[k]), sorted(there[k] - here[k]))
        for k in keys if here[k] and there[k] - here[k]
    }


def run_option_replacements(duck, record_ids) -> list[Replacement]:
    """What replaced each of *record_ids* that is run-option stale, grouped by
    function, variable and option sets. For the log: the save that replaces
    results and the load that leaves them out both print these."""
    rows = duck.fetchall(
        "SELECT st.function_name, st.type, st.judged_by_scope, st.record_id, r.schema_id, "
        "inv.distribute, inv.as_table, inv.for_columns, inv.across_variants, inv.iteration_level, "
        f"(SELECT max(s.scope) FROM ({_SCOPED_RUNS_SQL}) s JOIN _run_invocation ri USING (run_id) "
        " WHERE ri.invocation_id = inv.invocation_id) "
        f"FROM {RUN_OPTION_STALE_MACRO}(record_ids := ?::VARCHAR[]) st "
        "JOIN _record r ON r.record_id = st.record_id "
        "JOIN (SELECT output_record_id, min(invocation_id) AS invocation_id "
        "      FROM _invocation_output GROUP BY output_record_id) p "
        "     ON p.output_record_id = st.record_id "
        "JOIN scidb_invocation() inv ON inv.invocation_id = p.invocation_id "
        "WHERE st.stale",
        [sorted(record_ids)],
    )
    if not rows:
        return []
    groups: dict = {}
    for fn, out_type, scope, rid, sid, dist, at, fc, av, lvl, old_scope in rows:
        key = (fn, out_type, scope, run_options_label(dist, at, fc, av, lvl))
        groups.setdefault(key, []).append((rid, sid, old_scope or ""))
    fns = sorted({k[0] for k in groups})
    newest = current_run_options(duck, fns)
    runs = {
        (fn, out_type, scope): run_id
        for fn, out_type, scope, run_id in duck.fetchall(
            "SELECT i.function_name, o.type, COALESCE(s.scope, ''), arg_max(ri.run_id, run.timestamp) "
            "FROM _run_invocation ri JOIN _run run USING (run_id) "
            "JOIN _invocation i USING (invocation_id) "
            "JOIN _invocation_output io USING (invocation_id) "
            "JOIN _record o ON o.record_id = io.output_record_id "
            f"LEFT JOIN ({_SCOPED_RUNS_SQL}) s ON s.run_id = ri.run_id "
            "WHERE i.function_name IN (SELECT unnest(?::VARCHAR[])) GROUP BY ALL",
            [fns],
        )
    }
    return [
        Replacement(
            function=fn, output_type=out_type, old_options=old,
            new_options=newest.get((fn, out_type, scope), "?"),
            run_id=runs.get((fn, out_type, scope)), scope=scope,
            old_scopes=tuple(sorted({r[2] for r in recs})),
            record_ids=tuple(sorted(r[0] for r in recs)),
            places=len({r[1] for r in recs}),
        )
        for (fn, out_type, scope, old), recs in sorted(groups.items())
    ]


@dataclass(frozen=True)
class CurrentRecords:
    """What :func:`current_record_ids` decided, with the counts its callers log."""

    kept: frozenset
    #: {record_id: variant key} of every record considered.
    variant_keys: dict
    #: Locations where an older run-option set lost to a newer one.
    superseded_families: int = 0
    #: Records dropped by the run-option family rule, and by the global
    #: run-option / renamed-function / hand-save rules.
    dropped_by_family: int = 0
    dropped_globally: int = 0
    #: {superseded_by: record ids}, without the plain newer_version case.
    dropped: dict = field(default_factory=dict)


def current_record_ids(
    duck, rows, *, context: str = "current_record_ids", include_excluded: bool = False
) -> CurrentRecords:
    """THE "which records are current" rule, read from ``scidb_current_record()``.

    ``rows`` are ``(record_id, type, schema_id, timestamp)``: the candidates a
    caller wants an answer for, each at its newest save. Every caller passes
    whole locations (every saved record of a type at the locations it asks
    about), so the answer is the database's: a record is current when it is
    the newest record of its variant (:func:`variant_keys_batch`) at its own
    ``(type, schema_id)``, after four supersession rules, applied in this
    order (``superseded_by`` names the one that dropped a record):

    1. **Run-option families** (``run_options_family``). ``distribute`` /
       ``as_table`` / ``across_variants`` are folded into ``invocation_id``, so
       re-running unchanged code under another flag writes a second record at
       the same location. Within one variant at one location holding records
       from more than one option set, only the set holding the most recently
       saved record survives.
    2. **Global run-option rule** (``run_options``,
       :func:`run_option_superseded_records`): a record produced under an
       option set other than the one its function last ran under (per output
       variable, :func:`current_run_options`) is stale even where it is the
       only record.
    3. **Renamed functions** (``renamed``): a record of a since-renamed step
       (``_function_rename``, written by ``scidb.store.rename``) saved before
       the rename is history. The recorded name is identity, so
       ``filter_emg``'s records and ``emg_alice.filter_emg``'s are two
       variants at one location: without this a load after Share as library
       was ambiguous, and a downstream step ran once per name. A record the
       OLD name writes after the rename is current again.
    4. **Hand saves replace** (``hand_save``). A record saved by hand
       (``Var.save(...)``: the raw variant, or a ``__save__`` invocation when
       the save carried extra keyword arguments) supersedes every OTHER
       variant's records saved before it at its location. A pipeline run saved
       after it coexists with it as its own variant.

    ONE OWNER (P4, 2026-11-01; SQL since B3, 2026-12-08): the rule lives in
    the database (:func:`current_record_macros`), and ``load(version_id=
    "latest")`` (``DatabaseManager._find_record``), node state
    (:func:`latest_at_location_batch`, :func:`~scidb.provenance.changed_inputs.replaced_inputs_behind`), the location
    picker (:func:`current_records_by_schema_batch`) and MATLAB / raw SQL all
    read it, so what a load returns and what staleness compares against cannot
    differ.

    Excluded records are candidates only with ``include_excluded``
    (``inspect.records(include_excluded=True)``). A record kept as lineage
    after its data was deleted (plan D2, D9) is never current: its save events
    went with its data (``scidb.store.deleted_records``); a row with no
    timestamp is dropped here too.
    """
    started = time.perf_counter()
    rows = list(rows)
    no_save = [r[0] for r in rows if r[3] is None]
    if no_save:
        logger.debug(
            "%s: %d candidate(s) have no save event (data deleted?); not current: %s",
            context, len(no_save), no_save[:5],
        )
        rows = [r for r in rows if r[3] is not None]
    if not rows:
        return CurrentRecords(kept=frozenset(), variant_keys={})
    wanted = {r[0] for r in rows}
    types = sorted({r[1] for r in rows})
    verdicts = _current_record_rows(duck, types, include_excluded=include_excluded)
    kept: set = set()
    vkeys: dict = {}
    by_rule: dict = {}
    dropped: dict = {}
    family_groups: set = set()
    for rid, rtype, sid, vkey, *key_cols, is_current, superseded_by in verdicts:
        if rid not in wanted:
            continue
        vkeys[rid] = _variant_key_tuple(key_cols)
        if is_current:
            kept.add(rid)
        elif superseded_by is not None:
            by_rule[superseded_by] = by_rule.get(superseded_by, 0) + 1
            if superseded_by != SUPERSEDED_NEWER:
                dropped.setdefault(superseded_by, []).append(rid)
            if superseded_by == SUPERSEDED_FAMILY:
                family_groups.add((rtype, sid, vkey))
    unanswered = wanted - vkeys.keys()
    if unanswered:
        # The caller passed a record the view does not hold (excluded without
        # include_excluded, or no save event): it cannot be current.
        logger.debug(
            "%s: %d candidate(s) are not in %s() (excluded or no save): %s",
            context, len(unanswered), CURRENT_RECORD_MACRO, sorted(unanswered)[:5],
        )
    by_family = by_rule.get(SUPERSEDED_FAMILY, 0)
    globally = sum(
        n for rule, n in by_rule.items() if rule not in (SUPERSEDED_FAMILY, SUPERSEDED_NEWER)
    )
    logger.debug(
        "%s: %d of %d candidate(s) current over %d type(s) in %.1f ms; superseded %s",
        context, len(kept), len(wanted), len(types),
        (time.perf_counter() - started) * 1000, by_rule or "none",
    )
    return CurrentRecords(
        kept=frozenset(kept),
        variant_keys=vkeys,
        superseded_families=len(family_groups),
        dropped_by_family=by_family,
        dropped_globally=globally,
        dropped=dropped,
    )


def current_records_by_schema_batch(duck, variable_name: str) -> dict:
    """Batched :func:`_current_records_by_schema`, which delegates here.

    ``{schema_id: [record_id, ...]}``: the CURRENT records of a variable at
    each location, read from ``scidb_current_record()`` (THE rule,
    :func:`current_record_ids`) — the records a ``latest`` load returns and
    the next run consumes. One owner: before 2026-11-01 this kept its own
    (constants-only) variant key and its own copy of the run-option and
    renamed rules, and node state could disagree with the load path
    (2026-09-22, ``test_run_option_variants.py::
    TestNodeStateAgreesWithTheLoadPath``).
    """
    started = time.perf_counter()
    rows = sorted(
        (row[2], row[0]) for row in _current_record_rows(duck, [variable_name])
        if row[_VERDICT_COLUMNS.index("is_current")]
    )
    out: dict = {}
    for sid, rid in rows:
        out.setdefault(sid, []).append(rid)
    logger.debug(
        "current_records_by_schema(%s): %d current record(s) at %d location(s) in %.1f ms",
        variable_name, len(rows), len(out), (time.perf_counter() - started) * 1000,
    )
    return out


def replaced_by_another_site(duck, variable_name: str, site_of: "dict[str, str]") -> dict:
    """``{schema_id: [record_id, ...]}``: each call site's newest record of a
    variable where ANOTHER call site of the same function has saved over it.

    A variant is the function, its constants and the input LOCATIONS, not which
    variable was read. So ``scale(A) -> Out`` and ``scale(B) -> Out`` are one
    variant, only the newer of the two is current, and running either would
    make the other read "not run" for ever. A load still returns the current
    one; this is for the question "has this call site done its work"
    (``status.step_status``). *site_of*: ``{invocation_id: call_id}``; a record
    a hand save replaced is not listed, nor is one an invocation outside
    *site_of* made."""
    col = {c: i for i, c in enumerate(_VERDICT_COLUMNS)}
    winner: dict = {}
    dropped: dict = {}
    for row in _current_record_rows(duck, [variable_name]):
        group = (row[col["schema_id"]], row[col["variant_key"]])
        site = site_of.get(row[col["invocation_id"]])
        if row[col["is_current"]]:
            winner[group] = site
        elif site is not None and row[col["superseded_by"]] == SUPERSEDED_NEWER:
            dropped.setdefault((group, site), []).append(row[col["record_id"]])
    lost = {k: rids for k, rids in dropped.items() if k[0] in winner and winner[k[0]] != k[1]}
    if not lost:
        return {}
    saved = saved_at_batch(duck, [r for rids in lost.values() for r in rids])
    out: dict = {}
    for ((sid, _variant), _site), rids in lost.items():
        out.setdefault(sid, []).append(max(rids, key=lambda r: (str(saved.get(r) or ""), r)))
    return out


def in_use_before(duck, record_ids, before: str) -> "dict[str, dict]":
    """The result each of *record_ids* took over from: ``{record_id:
    {record_id, invocation_id, same_values, same_code}}``, the newest save
    before *before* of the same variant (``scidb_current_record()``'s key) at
    the same location. Absent where nothing was there.

    :func:`earlier_results` answers another question: which earlier result is
    the best COMPARISON. That one may have been replaced long before the run,
    by the same step reading another file (2026-12-26). *before*: on
    ``_record_save.timestamp``'s clock."""
    ids = set(record_ids)
    if not ids:
        return {}
    types = [t for (t,) in _chunked_in(
        duck, "SELECT DISTINCT type FROM _record WHERE record_id IN ({ph})", sorted(ids))]
    col = {c: i for i, c in enumerate(_VERDICT_COLUMNS)}
    groups: dict[tuple, list] = {}
    for row in _current_record_rows(duck, list(dict.fromkeys(types))):
        groups.setdefault(tuple(row[col[c]] for c in ("type", "schema_id", "variant_key")), []).append(
            (row[col["record_id"]], row[col["invocation_id"]])
        )
    groups = {k: rows for k, rows in groups.items() if any(r in ids for r, _i in rows)}
    about = {
        rid: (saved, content) for rid, saved, content in duck.fetchall(
            "SELECT r.record_id, max(rs.timestamp) FILTER (WHERE rs.timestamp < ?), any_value(r.content_hash) "
            "FROM _record r JOIN _record_save rs ON rs.record_id = r.record_id "
            "WHERE r.record_id IN (SELECT unnest(?::VARCHAR[])) GROUP BY r.record_id",
            [before, [r for rows in groups.values() for r, _i in rows]],
        )
    }
    code = dict(_chunked_in(
        duck, "SELECT invocation_id, function_hash FROM _invocation WHERE invocation_id IN ({ph})",
        sorted({i for rows in groups.values() for _r, i in rows if i}),
    ))
    out: dict[str, dict] = {}
    for rows in groups.values():
        there = [(str(about[r][0]), r, i) for r, i in rows if r in about and about[r][0] is not None]
        if not there:
            continue
        _at, was, was_inv = max(there)
        for rid, inv in rows:
            if rid in ids and rid in about:
                out[rid] = {
                    "record_id": was, "invocation_id": was_inv,
                    "same_values": about[rid][1] == about[was][1],
                    "same_code": code.get(inv) == code.get(was_inv),
                }
    return out


def current_pipeline_records(duck, variable_name: str) -> list[tuple]:
    """``[(record_id, schema_id, invocation_id, function_name, variant_key)]``:
    the CURRENT records of a variable that a function saved (no hand saves)."""
    pick = [_VERDICT_COLUMNS.index(c) for c in (
        "record_id", "schema_id", "invocation_id", "function_name", "variant_key")]
    fn, current = _VERDICT_COLUMNS.index("function_name"), _VERDICT_COLUMNS.index("is_current")
    return [
        tuple(row[i] for i in pick)
        for row in _current_record_rows(duck, [variable_name])
        if row[current] and row[fn] not in (None, SAVE_FUNCTION_NAME)
    ]


def iteration_levels_batch(duck, invocation_ids) -> dict:
    """``{invocation_id: frozenset(schema keys the call iterated)}``; absent
    when the call recorded no level."""
    rows = _chunked_in(
        duck,
        "SELECT invocation_id, iteration_level FROM _invocation WHERE invocation_id IN ({ph})",
        list(dict.fromkeys(invocation_ids)),
    )
    return {inv: frozenset(level) for inv, level in rows if level is not None}


def current_record_counts(duck) -> dict:
    """``{variable type: N}``: how many records of each type are CURRENT, by
    THE rule (``scidb_current_record()``, :func:`current_record_ids`): what a
    ``latest`` load returns, every variant counted. Excluded records are no
    candidates, so they are not counted.

    The database is append-only, so a type's row count in ``_record`` grows
    with every re-run. This is the number beside it that does not (2026-12-13:
    the GUI's Data tab showed "88 records" for 44 locations run twice).
    """
    started = time.perf_counter()
    out = {
        t: int(n)
        for t, n in duck.fetchall(
            f"SELECT type, COUNT(*) FROM {CURRENT_RECORD_MACRO}() "
            "WHERE is_current GROUP BY type"
        )
    }
    logger.debug(
        "current_record_counts: %d current record(s) over %d type(s) in %.1f ms",
        sum(out.values()), len(out), (time.perf_counter() - started) * 1000,
    )
    return out


#: A record's recency is its NEWEST save event: ``rn = 1`` over
#: ``_record_save rm`` partitioned by record. Every "which record is newest"
#: query orders by this one window (``latest_at_location_batch`` here, and
#: ``DatabaseManager._find_record``, which dedups the save log with it).
LATEST_SAVE_PER_RECORD_SQL = (
    "ROW_NUMBER() OVER (PARTITION BY rm.record_id ORDER BY rm.timestamp DESC)"
)


def latest_at_location_batch(duck, record_ids) -> dict:
    """THE supersession ("latest") rule for staleness: for each record, what
    is now newest at its own ``(type, schema_id)``.

    ``{record_id: {"latest_variant", "type", "schema_id"}}``: ``latest_variant``
    is the CURRENT record of this record's variant at its ``(type,
    schema_id)`` by THE rule (:func:`current_record_ids`,
    :func:`variant_keys_batch`), NULL-safe on ``schema_id``; None when that
    variant has no current record there (superseded by run options, a
    rename, or a newer hand save). A record is superseded exactly when this
    is not itself (:func:`_is_superseded`).

    A newer record of ANOTHER variant at the location does not supersede it
    (decision 2026-11-01): the old "any newer record here" check made a
    constant sweep ping-pong — running ``low_hz=30`` reddened every consumer
    of ``low_hz=20``, permanently. A hand save still replaces, through the
    rule itself (rule 4).

    One owner since P4 stage 4 (2026-11-01): node state
    (``state._has_superseded_ancestor``) and :func:`~scidb.provenance.changed_inputs.replaced_inputs_behind` both
    ask this; the two per-record copies they used are gone. NULL
    ``schema_id`` (constant, PathInput and constant-glue records only — none
    of them is ever a variable input whose supersession is asked) is pinned
    by ``scidb/tests/test_latest_null_schema_id.py``.

    ``load(version_id="latest")`` (``_find_record``) asks the same owner, so
    a load and node state agree. Only the display rule
    (``variant_identity_batch.is_latest``) is deliberately separate.

    Ties on ``timestamp`` break on ``record_id`` descending, so the answer
    never flaps between two records saved in the same instant.
    """
    ids = list(dict.fromkeys(record_ids))
    if not ids:
        return {}
    meta_rows = _chunked_in(
        duck,
        "SELECT record_id, type, schema_id FROM _record WHERE record_id IN ({ph})",
        ids,
    )
    meta = {rid: (rtype, sid) for rid, rtype, sid in meta_rows}
    # No early return on an empty `meta`: a record that has vanished from
    # `_record` must still get an entry below, because both per-record helpers
    # return None for it and None != rid is what makes it read as superseded.
    types = sorted({rtype for rtype, _sid in meta.values()})

    # THE rule (scidb_current_record(), current_record_ids): the current record
    # of each variant at each location, run-option, renamed and hand-save
    # supersession included, exactly what a `latest` load returns.
    vkeys: dict = {}
    current_of: dict = {}  # (type, schema_id, variant key) -> current record
    if types:
        for rid, rtype, sid, vkey, *_rest, is_current, _superseded in _current_record_rows(
            duck, types
        ):
            vkeys[rid] = vkey
            if is_current:
                current_of[(rtype, sid, vkey)] = rid
    # An asked-about record that is no candidate (excluded, or its data
    # deleted) still has a variant: the current record of THAT variant.
    missing = [rid for rid in meta if rid not in vkeys]
    if missing:
        vkeys.update(
            duck.fetchall(
                f"SELECT record_id, variant_key FROM {RECORD_VARIANT_MACRO}"
                "(record_ids := ?::VARCHAR[])",
                [missing],
            )
        )

    out: dict = {}
    for rid in ids:
        if rid not in meta:
            # The record no longer exists: nothing is current for it.
            out[rid] = {
                "latest_variant": None,
                "type": None,
                "schema_id": None,
            }
            continue
        rtype, sid = meta[rid]
        out[rid] = {
            "latest_variant": current_of.get((rtype, sid, vkeys.get(rid))),
            "type": rtype,
            "schema_id": sid,
        }
    superseded = sum(1 for rid, info in out.items() if _is_superseded(rid, info))
    logger.debug(
        "latest_at_location_batch: %d rids, %d superseded", len(out), superseded
    )
    return out


def record_places(duck, record_ids) -> "dict[str, tuple]":
    """``{record_id: (variable type, schema_id)}``."""
    return {
        rid: (rtype, sid)
        for rid, rtype, sid in _chunked_in(
            duck, "SELECT record_id, type, schema_id FROM _record WHERE record_id IN ({ph})", record_ids
        )
    }


def newest_save_at_batch(duck, record_ids) -> "dict[str, str]":
    """``{record_id: when anything was last saved at its variable and place}``."""
    return dict(_chunked_in(
        duck,
        "SELECT a.record_id, max(rs.timestamp) FROM _record a "
        "JOIN _record r ON r.type = a.type AND r.schema_id IS NOT DISTINCT FROM a.schema_id "
        "JOIN _record_save rs ON rs.record_id = r.record_id "
        "WHERE a.record_id IN ({ph}) GROUP BY a.record_id",
        record_ids,
    ))


def _is_superseded(record_id: str, info: dict) -> bool:
    """Is *record_id* no longer the current record of its own variant, by the
    entry :func:`latest_at_location_batch` gave it?"""
    return info["latest_variant"] != record_id


def filtered_edges(duck) -> list:
    """``[(invocation_id, param_name, selector)]`` of every recorded call that
    filtered an input by a derived key (``scidb.Keep``)."""
    return duck.fetchall(
        "SELECT invocation_id, param_name, min(selector) FROM _invocation_input "
        "WHERE selector LIKE '%\"keep\"%' GROUP BY invocation_id, param_name ORDER BY 1, 2"
    )


def made_through_batch(duck, record_ids, invocations: dict, max_depth: int = 50) -> dict:
    """``{record_id: invocations[i]}`` for each record made by, or from data
    made by, an invocation in *invocations* (the nearest one)."""
    seeds = list(dict.fromkeys(record_ids))
    if not seeds or not invocations:
        return {}
    rec_to_inv, _consts, inv_var_inputs, *_rest = _build_upstream_closure(duck, seeds, max_depth)
    out: dict = {}
    for seed in seeds:
        level, seen = [seed], {seed}
        while level and seed not in out:
            producers = [rec_to_inv[rid][0] for rid in level if rid in rec_to_inv]
            found = next((i for i in producers if i in invocations), None)
            if found is not None:
                out[seed] = invocations[found]
                break
            level = [r for i in producers for r in inv_var_inputs.get(i, ()) if r not in seen]
            seen.update(level)
    return out


def _current_records_by_schema(duck, variable_name: str) -> dict:
    """``{schema_id: [record_id, ...]}`` for the *current* records of a variable
    type — the latest non-excluded record per ``(schema location, producing
    variant)``.

    A re-save creates a new record_id at the same ``(schema, variant)``; only the
    newest is current. Superseded records MUST NOT be enumerated: each one would
    otherwise contribute a stale invocation to the expected set (inflating
    ``counts`` and, in the re-save-before-first-run edge case, producing a false
    "missing" → false red). Distinct variants at one schema are kept separately —
    they are concurrently valid.

    Kept as the name node-state already calls; the work is
    :func:`current_records_by_schema_batch`, which resolves every candidate's
    producing variant in a fixed number of queries rather than two per record.
    """
    return current_records_by_schema_batch(duck, variable_name)


def _glue_virtualize(
    per_param: dict, cfg: dict
) -> dict:
    """Rewrite predicted source rids to virtual glue rids, per glued param.

    The save path routes a glued param's binding through a virtual record
    (``scidb.run.glue.fuse_glue``), so a prediction built from the raw records
    would compute a *different* ``invocation_id`` and report every node red.
    Both sides build the id from ``compute_glue_record_id`` with the set
    signature from :func:`scidb.run.glue.glue_set_signature` (the save side
    through ``virtual_rid_map``). The mode comes from ``cfg["glue_whole_table"]``:
    the stored ``_invocation.glue_whole_table`` for a config read from history,
    ``chain_whole_table`` for one built from live specs.

    A per-iteration chain (the default) signs with a constant, so it predicts
    exactly. A whole-table chain signs the whole input set, which is the one
    caveat: prediction enumerates the source variable's **current** records,
    while the run saw whatever it actually loaded. A run narrowed by ``where=``
    or ``schema_filter`` therefore has a different signature and its node reads
    as needing a re-run. That is a *conservative* failure (falsely red, never
    falsely green), and the signature is logged below so it is diagnosable
    rather than mysterious.
    """
    from scidb.run.glue import glue_set_signature
    from scidb.provenance.graph import compute_glue_record_id

    glue_chains = cfg.get("glue_chains") or {}
    if not glue_chains:
        return per_param
    whole_by_param = cfg.get("glue_whole_table") or {}

    out = dict(per_param)
    for param, (chain_h, _names) in glue_chains.items():
        by_schema = per_param.get(param)
        if not by_schema:
            continue
        all_rids = [rid for rids in by_schema.values() for rid in rids]
        whole_table = bool(whole_by_param.get(param, False))
        # The chain's *hash* is stored on the glue invocation, so reuse it
        # rather than re-hashing bodies this process may not have imported.
        sig = glue_set_signature(all_rids, whole_table)
        out[param] = {
            sid: [compute_glue_record_id(chain_h, rid, sig) for rid in rids]
            for sid, rids in by_schema.items()
        }
        logger.debug(
            "glue prediction: param=%s chain_hash=%s whole_table=%s "
            "set_signature=%s over %d record(s)",
            param,
            chain_h,
            whole_table,
            sig,
            len(all_rids),
        )
    return out


def _schema_locations(duck, schema_ids, schema_keys) -> dict:
    """``{schema_id: {key: value, ...}}`` (populated keys only) for the given
    schema rows — one query, so a prediction never asks per record."""
    ids = [s for s in dict.fromkeys(schema_ids) if s is not None]
    if not ids or not schema_keys:
        return {}
    cols = ", ".join(f'"{k}"' for k in schema_keys)
    rows = _chunked_in(
        duck,
        f"SELECT schema_id, {cols} FROM _schema WHERE schema_id IN ({{ph}})",  # noqa: S608
        ids,
    )
    return {
        sid: {k: v for k, v in zip(schema_keys, values) if v is not None}
        for sid, *values in rows
    }


def _output_locations_below_level(duck, invocation_ids, iterated, schema_keys) -> dict:
    """``{(invocation_id, projected location): {schema_id, ...}}`` — where each
    invocation wrote outputs strictly BELOW the level it iterated.

    The location is projected onto the iterated keys, so an invocation shared
    by several locations (a broadcast input binds the same edges at each) only
    answers for the ones it actually ran at. Batched: one query for the
    outputs, one for their locations.
    """
    ids = [i for i in dict.fromkeys(invocation_ids) if i]
    if not ids:
        return {}
    rows = _chunked_in(
        duck,
        "SELECT DISTINCT io.invocation_id, r.schema_id "
        "FROM _invocation_output io "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "WHERE io.invocation_id IN ({ph})",
        ids,
    )
    locations = _schema_locations(duck, [sid for _inv, sid in rows], schema_keys)
    iterated_set = set(iterated)
    out: dict = {}
    for inv_id, sid in rows:
        loc = locations.get(sid, {})
        if set(loc) > iterated_set:
            projected = tuple(loc.get(k) for k in iterated)
            out.setdefault((inv_id, projected), set()).add(sid)
    return out


def _schema_ids_at_level(duck, iterated, schema_keys) -> dict:
    """``{(value, ...) over the iterated keys: schema_id}`` for every schema
    row populated at EXACTLY that level — one query over `_schema`, which
    holds one row per location and is small. No iterated key is one call over
    the whole dataset, which has an id but no row: looked up in the table it
    was never found, so such a node read red after every run (2026-12-16)."""
    from scidb.store.sciduck import WHOLE_DATASET_SCHEMA_ID

    keys = list(schema_keys or [])
    iterated_set = set(iterated or [])
    if not iterated_set:
        return {(): WHOLE_DATASET_SCHEMA_ID}
    if not keys:
        return {}
    cols = ", ".join(f'"{k}"' for k in keys)
    try:
        rows = duck.fetchall(f"SELECT schema_id, {cols} FROM _schema", [])  # noqa: S608
    except Exception:
        return {}
    out: dict = {}
    for sid, *values in rows:
        loc = {k: v for k, v in zip(keys, values) if v is not None}
        if set(loc) == iterated_set:
            out[tuple(loc.get(k) for k in iterated)] = sid
    return out


def iterated_keys_for_invocations(duck, invocation_ids, schema_keys) -> "list[str] | None":
    """The schema keys a set of invocations ITERATED, read off the records
    they produced — the populated keys of their output locations, in dataset
    order; a ``distribute`` invocation saves one level below where it
    iterated, so its deepest key is dropped. ``None`` when nothing was
    produced (nothing to read a level from). Batched: one query."""
    ids = [i for i in dict.fromkeys(invocation_ids) if i]
    keys = list(schema_keys or [])
    if not ids or not keys:
        return None
    cols = ", ".join(f'MAX(CASE WHEN s."{k}" IS NOT NULL THEN 1 ELSE 0 END)' for k in keys)
    rows = _chunked_in(
        duck,
        f"SELECT LIST(DISTINCT inv.distribute_to), {cols} "  # noqa: S608
        "FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "LEFT JOIN _schema s ON s.schema_id = r.schema_id "
        "WHERE inv.invocation_id IN ({ph})",
        ids,
    )
    populated: set[str] = set()
    targets: set[str] = set()
    saw_any = False
    for named, *flags in rows:
        if not named and not any(f for f in flags if f):
            continue
        saw_any = True
        targets.update(t for t in (named or ()) if t)
        populated.update(k for k, f in zip(keys, flags) if f)
    if not saw_any:
        return None
    return _drop_distribute_targets(keys, populated, targets)


def _predict_config_invocations(
    duck,
    fn_hash: str,
    cfg: dict,
    into: set,
    defaults: dict | None = None,
    *,
    fn_name: str | None = None,
    db=None,
) -> None:
    """Add expected ``(invocation_id, schema_id)`` pairs for one config × current
    input data into ``into``.

    The prediction has to bind inputs exactly as the save path did, and that
    depends on where the call ITERATED relative to where each input's records
    sit (``cfg["iterated_keys"]``, read off the config's own outputs by
    :func:`function_variant_configs`):

    * an input whose records sit AT the iterated level binds one record per
      call — several records at one location are variants, and each is its
      own invocation (a cross product, as before);
    * an input whose records sit BELOW it (cycles pooled per trial) is
      AGGREGATED: every record under the location is one edge of ONE
      invocation, under the real parameter name (the save path's
      the typed ``GraphRecord.bindings`` since 2026-09-20);
    * an input COARSER than the level broadcasts: the record at the enclosing
      location binds at every location beneath it.

    With *db*, the locations a run leaves out of an aggregated input
    (``store.exclusions.excluded_below_level``) are left out here too.

    Without a known level (a config with no outputs yet, or the never-run
    fallback) the old per-location cross product is used.

    An aggregating call auto-splits its pooled records by variant group
    (``scidb.run.bindings.variant_signature`` of each record's derived branch
    params — one call per group, Cartesian across split inputs, exactly as
    the save path expands its combos), so the prediction is grouped the same
    way with the same recipe. A ``ColumnSelection`` input pools every group
    (it never splits on the save side either), and so does an input the run
    pooled explicitly — ``cfg["across_variants"]``, read back from
    ``_invocation.across_variants``, the fact the save wrote for exactly this
    reader (until 2026-09-20 it was not recorded, and such a config predicted
    split invocations that were never written).
    """
    import itertools

    from scidb.provenance.graph import (
        compute_constant_record_id,
        compute_invocation_id,
        compute_merge_record_id,
        compute_pathinput_record_id,
        parse_merge_spec,
    )

    input_types = cfg["input_types"]
    if not input_types:
        return  # PathInput/no-DB-input config — realized_inputless_invocations covers it
    # A Merge-fed argument (docs/claude/merge-node.md) binds the Merge record
    # plus EVERY constituent record its join reads at the location
    # (scidb.run.merge_lineage): pooled, never a cross product; a coarser
    # constituent broadcasts. It is predicted from its constituents' types.
    merges = {
        p: spec
        for p, spec in ((p, parse_merge_spec(v)) for p, v in input_types.items())
        if spec is not None
    }
    merge_bindings = [
        (p, compute_merge_record_id(input_types[p])) for p in sorted(merges)
    ]
    input_types = {p: v for p, v in input_types.items() if p not in merges}
    # A derived-key filter is predicted with its keys' definitions as they are
    # NOW, so an edited key leaves the invocations it made unexpected.
    from scidb.provenance.keep_drift import current_selectors
    from scidb.provenance.intent import selects_columns

    selectors = current_selectors(db if db is not None else duck, cfg["selectors"])
    across_variants = sorted(cfg.get("across_variants") or [])
    # A Parameter-fed glued constant's edge binds the virtual glue record the
    # config recorded (cfg["constant_glue"]), not the raw constant.
    recorded_glue = cfg.get("constant_glue") or {}
    const_bindings = [
        (p, recorded_glue.get(p) or compute_constant_record_id(v))
        for p, v in cfg["constants"].items()
    ]
    # Display-only constants are edges too, carrying their marker selector
    # (scidb.model.display), exactly as the save path wrote them.
    display_bindings = [
        (p, compute_constant_record_id(v), DISPLAY_SELECTOR)
        for p, v in sorted((cfg.get("display") or {}).items())
    ]
    path_outputs = cfg.get("path_outputs") or None
    # PathInput edges are identity (provenance_save._pathinput_bindings): the
    # stored spec is the verbatim `to_key()` the save path hashed. A
    # PathInput-fed glue's edge binds the virtual glue record the config
    # recorded (cfg["pathinput_glue"]).
    recorded_pi_glue = cfg.get("pathinput_glue") or {}
    const_bindings += [
        (p, recorded_pi_glue.get(p) or compute_pathinput_record_id(spec))
        for p, spec in sorted((cfg.get("path_inputs") or {}).items())
    ]
    # A narrowed call's edge, and the rule that decides which rows it read.
    selection_json = cfg.get("selection")
    selection_axis = None
    if selection_json:
        selection_axis = SelectionAxis.from_json(selection_json)
        const_bindings.append(
            (_SELECTION_PARAM, compute_selection_record_id(selection_json))
        )
    const_bindings += merge_bindings
    # ``defaults`` is ``{vtype: {schema_id: [rid, ...]} | None}`` from
    # ``variant_pins.default_records_by_schema``: when a pin reaches an input
    # type, a run feeds the PINNED DEFAULT records to an unnamed input
    # (foreach._load_var_type_as_spread), so the prediction must enumerate those
    # and not every current variant, or a pinned chain plans red forever. A
    # pooled (AcrossVariants) param loads every variant and keeps the full set.
    defaults = defaults or {}
    per_param = {}
    for param, vtype in input_types.items():
        pinned = defaults.get(vtype)
        if pinned is not None and param not in across_variants:
            per_param[param] = pinned
        else:
            per_param[param] = _current_records_by_schema(duck, vtype)
    # Every candidate record's variant identity, in one closure build — the
    # aggregation grouping below reads it. Computed on the RAW rids; a glued
    # param's virtual rid inherits its source's (positional: the virtual map
    # preserves order).
    raw = dict(per_param)
    bp_by_rid = branch_params_batch(
        duck, [rid for m in raw.values() for rids in m.values() for rid in rids]
    )
    # Glued params bind to a virtual record, not the raw one — predict the
    # same id the save path wrote.
    per_param = _glue_virtualize(per_param, cfg)
    for p, by_sid in per_param.items():
        if by_sid is raw.get(p):
            continue
        for sid, rids in by_sid.items():
            for raw_rid, virt in zip(raw[p].get(sid, []), rids):
                bp_by_rid[virt] = bp_by_rid.get(raw_rid, {})
    # Each Merge constituent's current records, in join order.
    merge_parts = {
        p: [_current_records_by_schema(duck, t) for t in spec["types"] if t]
        for p, spec in merges.items()
    }
    param_names = list(input_types.keys()) + sorted(merges)
    # (invocation_id, schema_id, location) of the level-aware branch, whose
    # output locations are settled after the loop in one batched read.
    planned: list = []

    def _emit(choices_by_param: dict, sid, location: "tuple | None" = None) -> None:
        choices = [choices_by_param[p] for p in param_names]
        for combo in itertools.product(*choices):
            bindings = [
                (p, rid, selectors.get(p)) for p, rids in combo for rid in rids
            ]
            bindings += [(p, crid, None) for p, crid in const_bindings]
            bindings += display_bindings
            inv_id = compute_invocation_id(
                fn_hash,
                cfg["as_table"],
                cfg["distribute"],
                bindings,
                across_variants=across_variants,
                # The level this config RAN at, so the prediction names the
                # invocations its run wrote. A never-run fallback config has
                # none (config_from_inputs): every pair is missing anyway.
                iteration_level=cfg.get("iteration_level"),
                # The recorded name is identity too (compute_invocation_id).
                function_name=fn_name,
                path_outputs=path_outputs,
            )
            if location is None:
                into.add((inv_id, sid))
            else:
                planned.append((inv_id, sid, location))

    iterated = cfg.get("iterated_keys")
    schema_keys = list(cfg.get("schema_keys") or [])
    if iterated is None or not schema_keys:
        # No level known: a Merge reads, per location, every constituent
        # record stored exactly there (the never-run fallback's rough rule).
        merge_by_sid: dict = {}
        for p, parts in merge_parts.items():
            union: dict = {}
            for by_sid in parts:
                for sid, rids in by_sid.items():
                    union.setdefault(sid, []).extend(rids)
            merge_by_sid[p] = union
        maps = list(per_param.values()) + list(merge_by_sid.values())
        common_schema = set.intersection(*[set(m.keys()) for m in maps]) if maps else set()
        for sid in common_schema:
            # one record per choice: (param, [rid]); a Merge is ONE choice
            choices = {p: [(p, [rid]) for rid in per_param[p][sid]] for p in per_param}
            choices.update(
                {p: [(p, sorted(set(m[sid])))] for p, m in merge_by_sid.items()}
            )
            _emit(choices, sid)
        return

    # Where every record of every param sits, in one query.
    all_sids = {sid for m in per_param.values() for sid in m}
    all_sids |= {sid for parts in merge_parts.values() for m in parts for sid in m}
    locations = _schema_locations(duck, all_sids, schema_keys)
    iterated_set = set(iterated)

    def _left_out(vtype: str, by_sid: dict) -> set:
        """The locations a run leaves out of this input: excluded below its level."""
        below = [sid for sid in by_sid if set(locations.get(sid, {})) - iterated_set]
        if db is None or not below:
            return set()
        from scidb.store.exclusions import excluded_below_level

        gone = excluded_below_level(db, vtype, [locations[sid] for sid in below], iterated)
        return {sid for sid, out in zip(below, gone, strict=True) if out}

    def _project(loc: dict) -> tuple:
        return tuple(loc.get(k) for k in iterated)

    # For each param: the locations (projected onto the iterated keys) it can
    # serve, and how — one record per call (at level), all records pooled
    # (below), or the enclosing record broadcast (coarser).
    at_level: dict[str, dict] = {}  # param -> {L: [rid, ...]}  (cross product)
    pooled: dict[str, dict] = {}  # param -> {L: [rid, ...]}  (one edge set)
    coarse: dict[str, list] = {}  # param -> [(loc, [rid, ...])]
    for p, by_sid in per_param.items():
        # The keys this input's table has, as ``narrow_inputs`` saw them: one
        # with no value anywhere is no column, and constrains nothing.
        param_columns = {k for sid in by_sid for k in locations.get(sid, {})}
        left_out = _left_out(input_types[p], by_sid)
        for sid, rids in by_sid.items():
            if sid in left_out:
                continue
            loc = locations.get(sid, {})
            if selection_axis is not None and not selection_axis.admits(loc, param_columns):
                continue  # the run this config names never read it
            populated = set(loc)
            if populated == iterated_set:
                at_level.setdefault(p, {}).setdefault(_project(loc), []).extend(rids)
            elif populated > iterated_set:
                pooled.setdefault(p, {}).setdefault(_project(loc), []).extend(rids)
            else:
                coarse.setdefault(p, []).append((loc, list(rids)))

    # A Merge constituent serves a location with every record at or below it
    # (pooled) plus the enclosing record (broadcast) -- how MergeLineage
    # picks rows, so the prediction binds what the run bound.
    merge_served: dict[str, list] = {}  # p -> [({L: [rid]}, [(loc, [rid])]) per constituent]
    for p, parts in merge_parts.items():
        served = []
        for vtype, by_sid in zip([t for t in merges[p]["types"] if t], parts, strict=True):
            part_columns = {k for sid in by_sid for k in locations.get(sid, {})}
            left_out = _left_out(vtype, by_sid)
            at_or_below: dict = {}
            enclosing: list = []
            for sid, rids in by_sid.items():
                if sid in left_out:
                    continue
                loc = locations.get(sid, {})
                if selection_axis is not None and not selection_axis.admits(loc, part_columns):
                    continue
                if set(loc) >= iterated_set:
                    at_or_below.setdefault(_project(loc), []).extend(rids)
                else:
                    enclosing.append((loc, list(rids)))
            served.append((at_or_below, enclosing))
        merge_served[p] = served

    def _merge_choice(p: str, L: tuple) -> "list | None":
        """Every constituent record the join reads at *L*, or None when the
        Merge's ``how`` skips *L* (exact/inner: a constituent is missing;
        left/right: the first/last is; outer: all are)."""
        present: list = []
        rids_all: list = []
        for at_or_below, enclosing in merge_served[p]:
            rids = list(at_or_below.get(L, []))
            rids += [
                rid
                for loc, rs in enclosing
                if all(loc.get(k) == v for k, v in zip(iterated, L) if k in loc)
                for rid in rs
            ]
            present.append(bool(rids))
            rids_all.extend(rids)
        how = merges[p]["how"]
        if not present:
            return None
        if how in ("exact", "inner"):
            ok = all(present)
        elif how == "left":
            ok = present[0]
        elif how == "right":
            ok = present[-1]
        else:
            ok = any(present)
        return sorted(set(rids_all)) if ok else None

    # Candidate locations: every projected location a non-coarse param has
    # data at; each param must be able to serve it.
    candidates: set = set()
    for m in list(at_level.values()) + list(pooled.values()):
        candidates |= set(m)
    for served in merge_served.values():
        for at_or_below, _enclosing in served:
            candidates |= set(at_or_below)
    # The OUTPUT location's schema row — the pair `present_invocation_schema_
    # pairs` will hold once the call has run. An aggregated input's records
    # sit below it, so it is looked up at the iterated level itself; before
    # the first run no row exists and the location travels as a tuple
    # (`state._schema_id_to_combo` reads either), which can only ever count
    # as missing — correct, since nothing was produced there.
    sid_by_location = _schema_ids_at_level(duck, iterated, schema_keys)
    for L in candidates:
        choices_by_param: dict = {}
        ok = True
        for p in param_names:
            if p in merges:
                rids = _merge_choice(p, L)
                if rids is None:
                    ok = False
                    break
                choices_by_param[p] = [(p, rids)]  # one pooled choice
            elif p in at_level and L in at_level[p]:
                choices_by_param[p] = [(p, [rid]) for rid in at_level[p][L]]
            elif p in pooled and L in pooled[p]:
                rids = pooled[p][L]
                if selects_columns(selectors.get(p)) or p in across_variants:
                    choices_by_param[p] = [(p, sorted(rids))]
                    continue
                groups: dict = {}
                for rid in rids:
                    groups.setdefault(variant_signature(bp_by_rid.get(rid, {})), []).append(rid)
                location = dict(zip(iterated, L))
                aligned = [
                    sig for sig in sorted(groups) if not signature_conflicts_with(sig, location)
                ]
                if not aligned:
                    ok = False  # every group contradicts the location: no call ran here
                    break
                choices_by_param[p] = [(p, sorted(groups[sig])) for sig in aligned]
            elif p in coarse:
                serving = [
                    (p, [rid])
                    for loc, rids in coarse[p]
                    if all(loc.get(k) == v for k, v in zip(iterated, L) if k in loc)
                    for rid in rids
                ]
                if not serving:
                    ok = False
                    break
                choices_by_param[p] = serving
            else:
                ok = False
                break
        if not ok:
            continue
        _emit(choices_by_param, sid_by_location.get(L, tuple(zip(iterated, L))), L)

    # A call may save BELOW the level it iterated: returned rows spread by a
    # schema-key column, or `distribute`. Its outputs then never sit at the
    # iterated location, so a pair naming that location could never be present
    # and the node read red after every clean run (combine_groups, 2026-11-05:
    # one call, 882 rows spread; `red — 1 expected invocation(s) not present`).
    # The locations such a call writes depend on the rows it returned, so they
    # can only be read back. The invocation id is still derived live, so a
    # changed input or edited function still shifts it to one with no outputs,
    # and that pair stays missing. A call's records and its graph commit in one
    # transaction, so an invocation with outputs has all of them.
    below = _output_locations_below_level(
        duck, [inv_id for inv_id, _sid, _L in planned], iterated, schema_keys
    )
    for inv_id, sid, L in planned:
        written = below.get((inv_id, L))
        if written:
            logger.debug(
                "expected_invocations(%s): invocation %s wrote %d location(s) below "
                "its level %s at %s — expecting those, not the level's own location",
                fn_name,
                inv_id,
                len(written),
                iterated,
                L,
            )
            into.update((inv_id, s) for s in written)
        else:
            into.add((inv_id, sid))


def config_from_inputs(inputs: dict, glue: dict | None = None) -> dict:
    """Build a variant config (same shape as :func:`function_variant_configs`
    entries) from a for_each-style ``inputs`` dict — used to predict expected
    invocations for a function that has never run yet.

    Mirrors ``ForEachConfig``'s own call-site view: a loadable spec becomes
    its variable TYPE name (every wrapper peeled through
    :mod:`scidb.model.input_spec`, the one unwrap), ColumnSelection contributes a
    selector, AcrossVariants a run option, a PathInput its name key
    (``path_inputs``), PathOutput/ColName are excluded, everything else is a
    constant. ``as_table``/``distribute``
    aren't expressible here → defaults.

    A ``Variant`` pin narrows WHICH records a run consumes but does not
    change its type, so — like ``where=`` — it is absent from the config: the
    edges of the run it produced already name exactly the pinned records.
    What it does NOT do is narrow the PREDICTION built from this config,
    which enumerates every current record of the type; see
    ``scidb/tests/test_variant_pin_node_state.py``.

    ``glue`` (the same value passed to ``for_each``) is normalized into the
    ``glue_chains`` shape ``function_variant_configs`` produces, so a glued
    never-run node predicts the virtual rids the first run will actually write.
    """
    from scifor import ColName

    from scidb.model.across_variants import AcrossVariants
    from scidb.model.input_spec import is_loadable, type_name
    from scidb.provenance.save import compute_input_selectors

    from scifor import Merge as _Merge

    try:
        from scifor import PathInput as _PathInput
        from scifor import PathOutput as _PathOutput
    except ImportError:
        _PathInput = _PathOutput = None

    input_types: dict = {}
    constants: dict = {}
    path_inputs: dict = {}
    across_variants: list = []
    for name, spec in inputs.items():
        if _PathInput is not None and isinstance(spec, _PathInput):
            # Its NAME, as the recorded configs carry it (reduced to the key
            # by `config_call_id` / the predict side): without it this call
            # id never matched the recorded one, and a run node predicted
            # extra, PathInput-less invocations that were never written.
            path_inputs[name] = spec.to_key()
            continue
        if _PathOutput is not None and isinstance(spec, _PathOutput):
            continue
        if isinstance(spec, ColName):
            continue
        if isinstance(spec, _Merge):
            # Named by its key, as call_site_inputs and the recorded
            # __merge__ edge name it (docs/claude/merge-node.md).
            input_types[name] = spec.to_key()
            continue
        if is_loadable(spec):
            if isinstance(spec, AcrossVariants):
                across_variants.append(name)
            # ONE unwrap (`input_spec`), so this never again knows about a
            # narrower set of wrappers than the forward `call_site_inputs`
            # does — a `Variant`-pinned input used to vanish from here
            # entirely, because a Variant is not a type.
            vt = type_name(spec)
            if vt is not None:
                input_types[name] = vt
        else:
            constants[name] = spec
    from scidb.run.glue import (
        chain_hash,
        chain_names,
        chain_whole_table,
        normalize_glue,
    )

    normalized = normalize_glue(glue)
    glue_chains = {
        param: (chain_hash(chain), tuple(chain_names(chain)))
        for param, chain in normalized.items()
    }
    glue_whole_table = {
        param: chain_whole_table(chain) for param, chain in normalized.items()
    }
    return {
        "input_types": input_types,
        "selectors": compute_input_selectors(inputs),
        "constants": constants,
        "glue_chains": glue_chains,
        "glue_whole_table": glue_whole_table,
        "path_inputs": path_inputs,
        "as_table": [],
        "distribute": False,
        "across_variants": sorted(across_variants),
    }


def realized_inputless_invocations(
    duck, fn_name: str, fn_hash: str | None = None
) -> set:
    """``{(invocation_id, schema_id)}`` for invocations of ``fn_name`` that have
    **no variable inputs** (only constants, or nothing) — i.e. PathInput-only
    loaders and similar source nodes.

    These have no DB input data to predict an expected set from, so their
    *realized* output locations ARE their expected set: present == expected →
    the node reports green when run, red when never run.

    That alone cannot see a partial run — un-run combos leave no trace in the
    graph. The live source those functions DO have is the filesystem, and
    ``state._discovery_gate`` consults it on top of this, so the node a user
    sees is red when files on disk have never been loaded. Nothing here
    changed: this is still the graph's honest answer, and the gate is a second
    question asked beside it.

    ``fn_hash`` restricts the result to invocations produced by that version of
    the function's source. **This is what makes an inputless loader notice a
    body edit.** Without it the realized set is whatever exists under any
    historical version, so expected ≡ present unconditionally and the node
    reports green forever however the code changes — the one route by which a
    function could be edited and leave its node still claiming to be current.
    A function *with* variable inputs has always been covered, because
    ``_predict_config_invocations`` folds the hash into ``invocation_id``; this
    closes the same loop for the case that never reaches prediction.

    Passing None keeps the old any-version behaviour, which is what the
    PathInput discovery check wants (``realized_inputless_schema_ids`` asks
    "where has this loader produced output", not "under which code").

    Pure structural read from the graph — no invocation_id recomputation, so no
    predicted-vs-realized drift.

    **Only outputs whose data is still there count** (``deleted_records.has_data_sql``,
    the same rule ``present_invocation_schema_pairs`` applies). A clear or a
    delete keeps lineage, so without this a deleted output stayed "expected"
    but could never be "present" again. Regression (loadXSENSOneFile,
    2026-12-08): trial "001" saved before ``trial`` was declared numeric,
    cleared, re-run at "1" → red forever. A deleted output whose file is still
    on disk is reported by ``state._discovery_gate`` instead.
    """
    from scidb.store.deleted_records import has_data_sql

    # One query. It was two PER INVOCATION — ~0.85 s of every canvas build for
    # a 450-file loader (cleanup-audit F15, measured 2026-09-24). An invocation
    # with a variable input is left to live prediction (the NOT EXISTS).
    hash_clause = "" if fn_hash is None else "AND inv.function_hash = ? "
    params = [fn_name] + ([] if fn_hash is None else [fn_hash])
    rows = duck.fetchall(
        f"SELECT DISTINCT inv.invocation_id, r.schema_id, {has_data_sql('r')} "
        "FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record r ON r.record_id = io.output_record_id "
        f"WHERE inv.function_name = ? {hash_clause}"
        "AND NOT EXISTS ("
        "  SELECT 1 FROM _invocation_input ii "
        "  JOIN _record ri ON ri.record_id = ii.input_record_id "
        "  WHERE ii.invocation_id = inv.invocation_id "
        f"  AND ri.type NOT IN {_types_sql(NON_VARIABLE_INPUT_TYPES)}"
        ")",
        params + list(NON_VARIABLE_INPUT_TYPES),
    )
    live = {(inv_id, sid) for inv_id, sid, has_data in rows if has_data}
    gone = {(inv_id, sid) for inv_id, sid, has_data in rows if not has_data} - live
    if gone:
        logger.debug(
            "realized_inputless_invocations(%s): left out %d location(s) whose "
            "data was deleted or cleared (lineage kept), e.g. schema_ids %s; "
            "%d with data remain",
            fn_name,
            len(gone),
            sorted({sid for _i, sid in gone})[:3],
            len(live),
        )
    return live


def is_inputless_function(duck, fn_name: str) -> bool:
    """True when no invocation of ``fn_name`` has a *variable* input.

    A PathInput / constant-only loader — the shape whose expected set cannot be
    predicted from upstream data, because there is no upstream data. Both
    callers that care (``scidb.provenance.locations`` for the picker's denominator, and
    ``state.check_node_state`` for the canvas badge) need the same answer, so it
    lives here with the rest of the graph queries rather than in either of them.

    A function with **no recorded invocations at all** also returns True — it
    has no variable inputs in the trivial sense. Callers that act on this must
    check for invocations separately; "never run" is not "inputless".
    """
    rows = duck.fetchall(
        "SELECT 1 FROM _invocation inv "
        "JOIN _invocation_input ii ON ii.invocation_id = inv.invocation_id "
        "JOIN _record r ON r.record_id = ii.input_record_id "
        "WHERE inv.function_name = ? "
        f"AND r.type NOT IN {_types_sql(NON_VARIABLE_INPUT_TYPES)} LIMIT 1",
        [fn_name, *NON_VARIABLE_INPUT_TYPES],
    )
    return not rows


def function_versions_recorded(duck, fn_name: str) -> set:
    """Every distinct ``function_hash`` ever recorded for ``fn_name``.

    Diagnostic only: lets a red node say "the source changed since this last
    ran" instead of leaving the user to guess between that, never-run, and
    partially-run — which all look identical from outside.
    """
    return {
        row[0]
        for row in duck.fetchall(
            "SELECT DISTINCT function_hash FROM _invocation WHERE function_name = ?",
            [fn_name],
        )
        if row[0]
    }


def realized_inputless_schema_ids(duck, fn_name: str, const_rids: dict) -> set:
    """Schema_ids where ``fn_name`` produced output via an **inputless** invocation
    whose constant inputs exactly match ``const_rids`` (``{param: constant_record_id}``).

    Used by the PathInput-node outdated check (``state.check_pathinput_node_state``)
    to find the locations the loader has *actually* produced under the current
    constant config. Constants are content-addressed, so matching is a plain
    record_id dict-equality — no value round-trip and no invocation_id recompute
    (the only hashing is the caller's ``compute_constant_record_id`` on the live
    constants, which is identical everywhere). PathInput specs are deliberately
    NOT part of this match: a template change does not fork a variant (see §10 #6).
    """
    by_inv: dict = {}
    for inv_id, sid in realized_inputless_invocations(duck, fn_name):
        by_inv.setdefault(inv_id, set()).add(sid)
    out: set = set()
    for inv_id, sids in by_inv.items():
        rows = duck.fetchall(
            "SELECT ii.param_name, ii.input_record_id, r.type "
            "FROM _invocation_input ii "
            "JOIN _record r ON r.record_id = ii.input_record_id "
            "WHERE ii.invocation_id = ? AND r.type IN (?, ?)",
            [inv_id, CONSTANT_TYPE, CONSTANT_GLUE_TYPE],
        )
        # A Parameter-fed glued constant is matched by its RAW constant (the
        # hop's source) — the value the caller's const_rids are built from.
        glue_src = glue_source_batch(
            duck, [rid for _p, rid, t in rows if t == CONSTANT_GLUE_TYPE]
        )
        recorded = {
            p: (glue_src.get(rid) or {}).get("record_id")
            if t == CONSTANT_GLUE_TYPE
            else rid
            for p, rid, t in rows
        }
        if recorded == const_rids:
            out |= sids
    return out


def expected_invocations_for_function(
    db,
    fn_name: str,
    fn_hash: str,
    inputs_fallback: dict | None = None,
    call_id: str | None = None,
    glue_fallback: dict | None = None,
    _timings: dict | None = None,
) -> set:
    """Expected ``{(invocation_id, schema_id)}`` pairs for ``fn_name`` (§9c).

    Derived live from the graph (no persisted snapshot — see the removal of
    ``_for_each_expected``). Union of:
      * the realized inputless invocations of the function (zero-DB-input loaders
        whose expected set is exactly what they have produced — see
        :func:`realized_inputless_invocations`),
      * a live prediction from current input data for each variant config the
        function has already been run with (so input data added *after* the last
        run still surfaces as missing), and
      * a live prediction from ``inputs_fallback`` when provided — lets a
        never-run function enumerate its expected combos from its declared inputs.

    ``call_id`` scopes the check to ONE call site: only variant configs whose
    :func:`config_call_id` matches contribute (predictions AND realized
    inputless pairs, the latter restricted to matching configs'
    ``invocation_ids``), so a fn reused across call sites never blurs — one
    site's partial run cannot redden another's fully-run node.

    Each pair's presence (an output of that invocation at that schema location)
    is the completeness signal — see :func:`present_invocation_schema_pairs`.

    Note: a zero-input function (e.g. a PathInput-only loader) has no input data
    to enumerate, so it contributes only the invocations it has already realized
    **under the current ``fn_hash``**. From this function alone such a node
    reports **green** (run, even partially, with the code as it stands) or
    **red** (never run, or run only by a since-edited version).

    "Even partially" is the limit of what the graph can say, and it is not the
    answer a user gets: ``state.check_node_state`` asks the filesystem too
    (``_discovery_gate``), so a loader with files it has never loaded reads red.
    Callers reading this function directly get the graph's answer and should
    not present it as node state.
    """
    import time as _time

    duck = db._duck
    expected: set = set()
    # Sub-phases for the caller's [timing] line (`state.check_node_state`):
    # this function was 5 s of a 6 s node-state pass (cleanup-audit F15).
    timings = _timings if _timings is not None else {}

    def _add(phase: str, t0: float) -> None:
        timings[phase] = timings.get(phase, 0.0) + (_time.perf_counter() - t0)

    _t = _time.perf_counter()
    configs = function_variant_configs(duck, fn_name)
    log_configs_sharing_a_call_id(fn_name, configs)
    configs = drop_superseded_glue_versions(duck, fn_name, configs)
    _add("expected.variant_configs", _t)
    if call_id is not None:
        matched = [c for c in configs if config_call_id(fn_name, c) == call_id]
        logger.debug(
            "expected_invocations(%s): call_id=%s matched %d/%d config(s)",
            fn_name,
            call_id,
            len(matched),
            len(configs),
        )
        configs = matched
        scoped_inv_ids = (
            set().union(*[c["invocation_ids"] for c in configs]) if configs else set()
        )

    # (a) realized inputless invocations (PathInput-only loaders, etc.),
    # restricted to the CURRENT version of the function's source. An edited body
    # empties this set, so every previously-realized combo drops out of
    # `expected`, the node reports needs-run, and re-running refills it under
    # the new hash. Without the restriction a PathInput-only loader could never
    # go red however much its code changed.
    _t = _time.perf_counter()
    realized = realized_inputless_invocations(duck, fn_name, fn_hash)
    if call_id is not None:
        realized = {(i, s) for i, s in realized if i in scoped_inv_ids}
    expected |= realized
    _add("expected.realized_inputless", _t)

    # Pinned defaults of the input types, resolved once per type through the
    # one owner (scidb.store.variant_pins); an empty pins table costs one tiny query.
    _t = _time.perf_counter()
    from scidb.store.variant_pins import default_records_by_schema, has_defaults

    defaults: dict = {}
    if has_defaults(db):
        fallback_types = (
            config_from_inputs(inputs_fallback, glue=glue_fallback)["input_types"]
            if inputs_fallback
            else {}
        )
        for vtype in {
            t for c in configs for t in c["input_types"].values()
        } | set(fallback_types.values()):
            defaults[vtype] = default_records_by_schema(db, vtype)
    _add("expected.pinned_defaults", _t)

    # (b) live prediction per known variant config × current input data
    _t = _time.perf_counter()
    replaced = _replaced_invocations(duck) if configs else {}
    for cfg in configs:
        if replaced and cfg["invocation_ids"] <= replaced.keys():
            # Its Parameter value is no longer in use: nothing will run it
            # again, so what it produced is all that is expected of it. New
            # data or edited code must not hold the step red for it.
            owed = present_invocation_schema_pairs(duck, cfg["invocation_ids"])
            logger.info(
                "expected_invocations(%s): %s; only its %d recorded result(s) are expected",
                fn_name,
                sorted({replaced[i] for i in cfg["invocation_ids"]}),
                len(owed),
            )
            expected |= owed
            continue
        _predict_config_invocations(
            duck, fn_hash, cfg, expected, defaults, fn_name=fn_name, db=db
        )
    _add("expected.predict", _t)

    # (c) live prediction from the declared inputs — the NEVER-RUN fallback,
    # and only that. A declaration says which types feed which parameters; it
    # cannot say at which schema level the call iterates, because that is
    # decided per run (`for_each(subject=[], trial=[])`). So a fallback
    # prediction always takes `_predict_config_invocations`' no-level branch
    # and enumerates one invocation per input LOCATION — right for a node
    # that has never run, and wrong for an aggregating one that has: those
    # per-location invocations were never written, so the node counted them
    # missing and could never plan green. (It went unnoticed because a call
    # site with `as_table` or `distribute` has a different call id from the
    # option-less `config_from_inputs` shape, so the fallback was skipped
    # there — the only aggregating node-state test in the suite.)
    #
    # History is authoritative about the level, so the fallback contributes
    # only when this call site has no recorded config of its own.
    if inputs_fallback:
        fallback_cfg = config_from_inputs(inputs_fallback, glue=glue_fallback)
        fallback_cid = config_call_id(fn_name, fallback_cfg)
        already_run = any(config_call_id(fn_name, c) == fallback_cid for c in configs)
        if (call_id is None or fallback_cid == call_id) and not already_run:
            _t = _time.perf_counter()
            _predict_config_invocations(
                duck, fn_hash, fallback_cfg, expected, defaults, fn_name=fn_name, db=db
            )
            _add("expected.predict", _t)
        elif already_run:
            logger.debug(
                "expected_invocations(%s): declared inputs match a recorded "
                "config (call_id=%s) — history decides the iteration level, "
                "not the declaration",
                fn_name,
                fallback_cid,
            )

    return expected


def variable_content_fingerprint(duck, variable: str) -> tuple[int, int]:
    """``(n_records, fingerprint)`` over a variable's non-excluded records.

    A cheap answer to "has this variable's CONTENT changed?", for caches that
    hold a whole variable and cannot be told when someone writes to it. Both
    halves derive from ``record_id``, which is a content hash, so:

    * re-running a function over unchanged inputs produces the SAME record_ids
      and leaves the fingerprint alone — a cache built before that run is still
      correct and must not be thrown away;
    * a run whose output differs anywhere writes new record_ids and changes the
      fingerprint, as does excluding or un-excluding a record.

    Deliberately NOT ``max(timestamp)`` over ``_record_save``: every execution
    appends a save event even when it stores nothing new (that table is the
    audit trail), so a timestamp watermark would invalidate on every re-run
    including the no-op ones.

    ``bit_xor`` over per-id hashes is order-independent and needs no sort, so
    this stays one aggregate scan whatever the row count.
    """
    row = duck.fetchone(
        "SELECT count(*), coalesce(bit_xor(hash(record_id)), 0) "
        "FROM _record WHERE type = ? AND " + not_excluded_sql("_record"),
        [variable],
    )
    if not row:
        return (0, 0)
    # Folded in: the schema-exclusion registry. A plot leaves excluded
    # locations out (scistackplotdb.load), so excluding or re-including a
    # trial must invalidate a cached frame exactly as a new record does.
    overrides = duck.fetchone(
        "SELECT coalesce(bit_xor(hash(CAST(changed_at AS VARCHAR) || CAST(status AS VARCHAR))), 0) "
        "FROM __scidb_schema_overrides"
    )
    salt = int(overrides[0] or 0) if overrides else 0
    return (int(row[0]), int(row[1] or 0) ^ salt)
