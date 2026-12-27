"""Write the bipartite provenance graph from the for_each save path.

This is the save-side companion to ``scidb.provenance.graph`` (identity + schema).
It writes the structural provenance graph:

- ``_record``     — one entity row per output and per constant
- ``_constant``   — value/repr/type for each constant entity
- ``_invocation`` — one activity row per unique function call
- ``_invocation_input``  — edges: call → its inputs (variables AND constants)
- ``_invocation_output`` — edges: call → its outputs (by output_num)
- ``_run`` / ``_run_invocation`` — append-only audit of this execution

Everything is content-addressed and inserted ``ON CONFLICT DO NOTHING``, so
re-running an identical pipeline writes no duplicate provenance — only a fresh
``_run`` row.

The graph is built from each ``GraphRecord`` the save path hands over: its
TYPED input edges (``bindings``, from ``RunBindings.for_combo``) plus the
``save_metadata`` carrying ``__fn`` / ``__fn_hash`` (function identity),
``__constants`` (``{param: value}`` — constant inputs), the ``__as_table`` /
``__distribute`` identity flags, and ``__invocation_id`` — the identity the
save stamped into the record, which :func:`record_run` recomputes from the
edges and refuses to disagree with.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any

from scicanonicalhash import canonical_hash

from scidb.run.bindings import Binding
from scidb.provenance.graph import (
    CONSTANT_GLUE_TYPE,
    CONSTANT_TYPE,
    PATHINPUT_GLUE_TYPE,
    MERGE_TYPE,
    MERGE_VALUE_TYPE,
    PATHINPUT_TYPE,
    PATHINPUT_VALUE_TYPE,
    SELECTION_TYPE,
    SELECTION_VALUE_TYPE,
    compute_selection_record_id,
    compute_constant_record_id,
    compute_invocation_id,
    compute_merge_record_id,
    compute_pathinput_record_id,
    constant_record_id_from_hash,
    constant_value_repr,
    constant_value_type,
    generate_run_id,
    normalize_as_table,
)

logger = logging.getLogger(__name__)

__all__ = [
    "GraphRecord",
    "record_run",
    "compute_input_selectors",
    "check_selector_round_trip",
    "record_direct_save",
    "invocation_identity",
]


def record_direct_save(
    duck, output_record_id: str, kwargs: dict, created_at: str
) -> None:
    """Anchor a direct ``.save(..., kw=v)`` call's non-schema kwargs in the graph
    as a *synthetic save invocation* (see ``provenance.SAVE_FUNCTION_NAME``).

    Inserts: one constant ``_record`` + ``_constant`` per kwarg, a synthetic
    ``_invocation`` (``function_name = SAVE_FUNCTION_NAME``, no real function), a
    ``_invocation_input`` edge per kwarg, and one ``_invocation_output`` edge
    (output_num 0) to the saved record. ``derived_branch_params`` then recovers
    the kwargs as branch params.

    Runs **inside the caller's transaction** (no begin/commit). Idempotent via
    ON CONFLICT DO NOTHING. No-op when ``kwargs`` is empty.
    """
    from scidb.provenance.graph import (
        CONSTANT_TYPE,
        SAVE_FUNCTION_NAME,
        compute_save_invocation_id,
    )

    if not kwargs:
        return

    save_inv_id = compute_save_invocation_id(output_record_id)
    entity_rows = []
    constant_rows = []
    input_edges = []
    for name, value in kwargs.items():
        chash = canonical_hash(value)
        crid = compute_constant_record_id(value)
        entity_rows.append((crid, created_at, CONSTANT_TYPE, None, chash, None))
        constant_rows.append(
            (crid, constant_value_repr(value), constant_value_type(value), chash)
        )
        input_edges.append((save_inv_id, str(name), crid, None))

    duck.bulk_insert(
        "_record",
        (
            "record_id",
            "created_at",
            "type",
            "schema_id",
            "content_hash",
            "schema_version",
        ),
        entity_rows,
        conflict_cols=["record_id"],
    )
    duck.bulk_insert(
        "_constant",
        ("record_id", "value_repr", "value_type", "content_hash"),
        constant_rows,
        conflict_cols=["record_id"],
    )
    duck.execute(
        "INSERT INTO _invocation "
        "(invocation_id, function_name, function_hash, as_table, distribute) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT (invocation_id) DO NOTHING",
        [save_inv_id, SAVE_FUNCTION_NAME, "", [], False],
    )
    duck.bulk_insert(
        "_invocation_input",
        ("invocation_id", "param_name", "input_record_id", "selector"),
        input_edges,
        conflict_cols=["invocation_id", "param_name", "input_record_id"],
    )
    duck.execute(
        "INSERT INTO _invocation_output (invocation_id, output_num, output_record_id) "
        "VALUES (?, ?, ?) ON CONFLICT (invocation_id, output_num) DO NOTHING",
        [save_inv_id, 0, output_record_id],
    )
    logger.debug(
        "record_direct_save: %s → save_inv %s with %d kwarg constant(s)",
        output_record_id,
        save_inv_id,
        len(kwargs),
    )


def compute_input_selectors(inputs: dict) -> dict:
    """Map each input param to its identity-affecting ``selector`` JSON, or None.

    Only ``ColumnSelection`` (the chosen columns) and ``Keep`` (a derived-key
    filter, with its keys' definitions) produce a selector,
    because selecting different columns of the same record is a different
    computation (§ ColumnSelection decision). It is found ANYWHERE in the
    wrapper stack (``input_spec.find_wrapper``): ``Fixed(Var["a"], …)`` and
    ``Variant(Var["a"], …)`` both carry one, and enumerating the stackings
    by hand covered the first and not the second. Fixed/Variant/Merge
    themselves resolve to whole records and need no selector; their effect
    is captured by *which* record_id the edge points at.

    The shape and the stored spelling belong to ``scidb.provenance.intent`` (the
    ``columns`` aspect): this function decides WHICH inputs carry a selection,
    ``intent.selector_json`` decides what one looks like. They used to be two
    independent normalizers — this one and the GUI's — agreeing by convention,
    which is how a ``for_columns`` selection reached storage as "no selection".

    ``iterate`` (for_columns) rides along since 2026-09-19: a per-column run
    over every column has no column list, so it had no selector at all and a
    GUI re-run from history handed the function the whole table (integration
    suite, test_dag_runs). Only written when set, so an ordinary column
    selection keeps its old identity.
    """
    from scifor import ColumnSelection

    from scidb.model.input_spec import find_wrapper
    from scidb.model.keep import Keep
    from scidb.provenance.intent import selector_json, with_keep

    out: dict = {}
    for param, spec in inputs.items():
        # Anywhere in the wrapper stack (`input_spec.find_wrapper`): a
        # selection under a `Fixed` was handled, one under a `Variant` was
        # not, and reached the graph as "no selection".
        cs = find_wrapper(spec, ColumnSelection)
        # `None` for a whole-variable input, and for an empty non-iterate
        # selection — normalize_columns folds those together.
        out[param] = selector_json(cs) if cs is not None else None
        # A derived-key filter sits beside the columns, for the same reason:
        # another part of the same record is another computation.
        keep = find_wrapper(spec, Keep)
        if keep is not None:
            out[param] = selector_json(with_keep(cs, keep.keys, keep.definitions))
    return out


def check_selector_round_trip(
    fn_name: str,
    asked: dict | None,
    recorded: dict | None,
    *,
    context: str = "",
) -> list[str]:
    """WARN for every param whose column selection was ASKED for and did not
    reach the recorded provenance edges. Returns the lost param names.

    The write half of the input-binding round trip
    (``docs/claude/input-binding-round-trip.md`` §5). *asked* is
    :func:`compute_input_selectors` — what the call requested. *recorded* is
    what the edges actually carry, ``{param: selector-or-None}``.

    Why this exists at all: until 2026-09-20 the save path had two edge
    assemblies, and the aggregation one wrote its edges from a dict with
    nowhere to put a selector, so every such edge carried ``selector=NULL``
    and a ``for_columns`` step re-ran from the canvas as a whole-table step.
    There is one assembly now (``RunBindings.for_combo``); this stays as the
    guard that an input the call selected on always reaches an edge.

    Log-only, and never raises: a lost selector is a diagnosis, not a reason
    to fail a run that has already computed its results. Same shape as the
    ``[coarse-input]`` line — both facts on one line, because a narrowing (or
    a widening) of what a function receives must never be silent.
    """
    from scidb.model.log import Log

    asked = asked or {}
    recorded = recorded or {}
    lost = [
        param
        for param, sel in asked.items()
        if sel and not recorded.get(param)
    ]
    if not lost:
        return []
    where = f" {context}" if context else ""
    for param in lost:
        Log.warn(
            f"[selector-lost] {fn_name}{where}: input '{param}' was called with "
            f"{asked[param]} but its provenance edge recorded no selector, so "
            f"every reader of this run — a GUI re-run, an export, skip_computed "
            f"— will bind the WHOLE variable. See "
            f"docs/claude/input-binding-round-trip.md §4."
        )
    return lost


# A saved output record awaiting graph insertion.
#
# ``meta`` is its ``save_metadata`` dict (``__fn`` / ``__fn_hash`` /
# ``__constants`` / ``__as_table`` / ``__distribute`` / ``__invocation_id``).
# ``bindings`` is the TYPED edge list the save path assembled
# (``RunBindings.for_combo``) — the record's consumed inputs live here and
# nowhere else since 2026-09-20; ``__upstream`` and ``__graph_var_bindings``
# no longer exist. ``invocation_id`` is what the save stamped into the
# record's version keys; ``record_run`` recomputes it from ``bindings`` and
# refuses to write a graph that disagrees with the record's own identity.
class GraphRecord:
    __slots__ = (
        "type_name",
        "schema_version",
        "output_num",
        "record_id",
        "meta",
        "bindings",
        "invocation_id",
        "pooled_params",
    )

    def __init__(
        self,
        type_name,
        schema_version,
        output_num,
        record_id,
        meta,
        bindings=(),
        invocation_id=None,
        pooled_params=(),
    ):
        self.type_name = type_name
        self.schema_version = schema_version
        self.output_num = output_num
        self.record_id = record_id
        self.meta = meta
        self.bindings = [Binding.coerce(b) for b in bindings]
        self.invocation_id = invocation_id
        self.pooled_params = pooled_params


# ---------------------------------------------------------------------------
# meta → identity inputs
# ---------------------------------------------------------------------------
def _parse_json_dict(val: Any) -> dict:
    """Coerce a value that may be a dict or a JSON string into a dict."""
    if val is None:
        return {}
    if isinstance(val, str):
        try:
            return dict(json.loads(val or "{}"))
        except (json.JSONDecodeError, TypeError):
            return {}
    if isinstance(val, dict):
        return dict(val)
    return {}


def _constant_bindings(meta: dict) -> dict[str, Any]:
    """Constant inputs from ``__constants`` → ``{param_name: value}``, plus the
    display-only ones from ``__display`` (scidb.model.display): those are not
    call-site identity, but they ARE edges of the invocation (marked with
    ``DISPLAY_SELECTOR``), so the invocation id moves when they change and
    every backward reader that rebuilds the id from stored edges agrees."""
    from scidb.model.display import DISPLAY_KEY

    out = _parse_json_dict(meta.get("__constants"))
    out.update(_parse_json_dict(meta.get(DISPLAY_KEY)))
    return out


def _constant_glue(meta: dict) -> dict[str, dict]:
    """Parameter-fed glue identities from ``__constant_glue`` →
    ``{param: {"chain": chain_hash, "glued": glued_hash}}``."""
    from scidb.run.glue import CONSTANT_GLUE_KEY

    return _parse_json_dict(meta.get(CONSTANT_GLUE_KEY))


def _display_names(meta: dict) -> frozenset:
    """The params of ``__display`` (display-only constants)."""
    from scidb.model.display import DISPLAY_KEY

    return frozenset(_parse_json_dict(meta.get(DISPLAY_KEY)))


def constant_selector(param: str, display: "frozenset | set") -> "str | None":
    """The selector of a constant edge: ``DISPLAY_SELECTOR`` for a
    display-only one, else None. THE one rule (save identity, record_run)."""
    from scidb.model.display import DISPLAY_SELECTOR

    return DISPLAY_SELECTOR if param in display else None


def constant_edge_rid(raw_record_id: str, entry: "dict | None") -> str:
    """The record a constant input's edge binds — THE one rule.

    A plain constant binds its own constant record. A Parameter-fed glued
    constant (``entry`` = its :data:`scidb.run.glue.CONSTANT_GLUE_KEY` entry)
    binds the virtual ``__constant_glue__`` record
    (:func:`scidb.run.glue.constant_glue_rid`), and the raw constant feeds that
    record's glue hop instead — so history keeps the Parameter's declared value
    and still invalidates on an edited glue body or glued value.

    Every site that spells a constant's edge goes through here:
    :func:`constant_bindings` (save identity and the skip gate's targets) and
    :func:`record_run` (the edges it writes).
    """
    from scidb.run.glue import constant_glue_rid

    return constant_glue_rid(raw_record_id, entry) if entry else raw_record_id


def constant_bindings(
    constants: dict, constant_glue: dict, display: "frozenset | set" = frozenset()
) -> list[Binding]:
    """The input edges a call's constants contribute (``constants`` holds RAW
    values; ``constant_glue`` is the call's ``__constant_glue`` value;
    ``display`` names the display-only ones, whose edges carry
    ``DISPLAY_SELECTOR``)."""
    return [
        Binding(param, constant_edge_rid(compute_constant_record_id(value),
                                         constant_glue.get(param)),
                constant_selector(param, display))
        for param, value in constants.items()
    ]


def _pathinput_specs(meta: dict) -> dict[str, str]:
    """PathInput identity keys from ``__inputs`` → ``{param_name: key_json_str}``.

    ``__inputs`` carries each loadable input's ``to_key()``; a PathInput's is its
    NAME as JSON (``{"__type": "PathInput", "name": ...}``). The full spec is
    not in the metadata (it would reach the record id) — ``record_run`` gets it
    as ``path_input_specs``.
    """
    inputs = _parse_json_dict(meta.get("__inputs"))
    out: dict[str, str] = {}
    for param, val in inputs.items():
        if not isinstance(val, str) or not val.startswith("{"):
            continue
        try:
            parsed = json.loads(val)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(parsed, dict) and parsed.get("__type") == "PathInput":
            out[param] = val
    return out


def _pathinput_name(key: str) -> "str | None":
    """The PathInput name inside an identity key (``to_key()`` JSON)."""
    from scidb.provenance.graph import parse_path_input_spec

    return (parse_path_input_spec(key) or {}).get("name") or None


def _log_moved_path_inputs(duck, pathinput_spec_rows: dict[str, str]) -> None:
    """INFO for every PathInput whose stored spec this run changes — the
    "data moved / other machine" case. Identity (the name) is unchanged, so
    nothing re-runs because of it; this line is how the move is visible."""
    if not pathinput_spec_rows:
        return
    from scidb.model.log import Log
    from scidb.provenance.graph import parse_path_input_spec

    ids = list(pathinput_spec_rows)
    stored = dict(
        duck.fetchall(
            f"SELECT record_id, value_repr FROM _constant_current WHERE record_id IN "
            f"({', '.join(['?'] * len(ids))})",
            ids,
        )
    )
    for rid, spec in pathinput_spec_rows.items():
        old = stored.get(rid)
        if old is None or old == spec:
            continue
        before, after = parse_path_input_spec(old) or {}, parse_path_input_spec(spec) or {}
        Log.info(
            f"[provenance] PathInput {after.get('name')!r}: location changed "
            f"({before.get('template')!r}, root {before.get('root_folder')!r}) -> "
            f"({after.get('template')!r}, root {after.get('root_folder')!r}); "
            f"identity is the name, so nothing re-runs because of it"
        )


def _pathinput_glue(meta: dict) -> dict[str, dict]:
    """PathInput-fed glue identities from ``__pathinput_glue`` →
    ``{param: {"chain": chain_hash}}``."""
    from scidb.run.glue import PATHINPUT_GLUE_KEY

    return _parse_json_dict(meta.get(PATHINPUT_GLUE_KEY))


def pathinput_edge_rid(pathinput_record_id: str, entry: "dict | None") -> str:
    """The record a PathInput input's edge binds — THE one rule, the
    PathInput twin of :func:`constant_edge_rid`.

    A plain PathInput binds its own ``__pathinput__`` record. A PathInput-fed
    glue (``entry`` = its :data:`scidb.run.glue.PATHINPUT_GLUE_KEY` entry)
    binds the virtual ``__pathinput_glue__`` record
    (:func:`scidb.run.glue.pathinput_glue_rid`), and the PathInput record
    feeds that record's glue hop — so an edited glue body moves the binding.

    Every site that spells a PathInput's edge goes through here:
    :func:`_pathinput_bindings` (save identity and :func:`record_run`) and
    the skip gate's target (``_for_each_prepare`` fills it).
    """
    from scidb.run.glue import pathinput_glue_rid

    return pathinput_glue_rid(pathinput_record_id, entry) if entry else pathinput_record_id


def _pathinput_bindings(meta: dict) -> list[Binding]:
    """The PathInput edges of a call, as identity bindings — one per
    PathInput-fed parameter, bound to the spec's ``__pathinput__`` record
    (or, behind glue, to its virtual glue record — :func:`pathinput_edge_rid`).

    Part of ``invocation_id`` since 2026-09-25 (reversing the 2026-06-21
    WON'T DO, ``docs/claude/database-model.md`` §11 item 6): without it a
    function whose only input is a PathInput — a library loader such as
    ``pandas.read_csv`` — got ONE invocation for every file it ever read, so
    two canvas nodes reading two files merged into one call site and their
    wiring was rewritten onto it. The binding is the PathInput's NAME (its
    ``to_key()``), never its template or root_folder, so moved data keeps its
    invocations.
    """
    glue = _pathinput_glue(meta)
    return [
        Binding(
            param,
            pathinput_edge_rid(compute_pathinput_record_id(spec), glue.get(param)),
            None,
        )
        for param, spec in sorted(_pathinput_specs(meta).items())
    ]


def variable_input_params(meta: dict) -> list[str]:
    """Params in ``__inputs`` bound to a **scidb variable**, not a PathInput.

    ``__inputs`` carries every loadable input's ``to_key()`` plus PathInput's
    (whose per-combo resolution lives in scifor, not scidb's variable loader).
    Only the non-PathInput ones consume stored records, so only they are
    expected to produce ``_invocation_input`` edges. Lets the save path tell
    "no input edges because the inputs were files/constants" (normal) from
    "no input edges although a stored record was consumed" (severed lineage).
    """
    pathinputs = _pathinput_specs(meta)
    return [p for p in _parse_json_dict(meta.get("__inputs")) if p not in pathinputs]


def _normalize_as_table(meta: dict, loadable_params: list[str]) -> list[str]:
    """Resolve the ``__as_table`` flag to a sorted list of aggregated params.

    Delegates to :func:`scidb.provenance.graph.normalize_as_table` so the save path and
    the skip/predict path (§9c) compute identical ``invocation_id``s.
    """
    return normalize_as_table(meta.get("__as_table"), loadable_params)


def invocation_identity(meta: dict, bindings) -> str:
    """The ``invocation_id`` of a call, from its save metadata and its TYPED
    input edges — the ONE recipe.

    Two callers, and they must agree by construction: the save path stamps
    the result into the record's version keys as ``__invocation_id`` (so a
    record's identity depends on the exact invocation that produced it —
    function hash, run options, every edge with its selector, every
    constant), and :func:`record_run` recomputes it from the edges it is
    about to write and refuses to write a graph that disagrees. Before
    2026-09-20 the record side used a second, dict-shaped spelling of the
    same rids (``__upstream``, with indexed keys) that was included in
    identity while the typed edge list was excluded; there is one spelling
    now.

    *bindings* are the variable edges (``bindings.Binding``); the constants
    come from ``meta["__constants"]`` and the PathInput specs from
    ``meta["__inputs"]`` (:func:`_pathinput_bindings`), and become edges here.
    """
    from scidb.provenance.graph import compute_invocation_id

    var_b = [Binding.coerce(b) for b in bindings]
    const_b = _constant_bindings(meta)
    loadable_params = list(_parse_json_dict(meta.get("__inputs")).keys()) or [
        b.param for b in var_b
    ]
    as_table = _normalize_as_table(meta, loadable_params)
    distribute = bool(meta.get("__distribute", False))
    edges: list[Binding] = list(var_b)
    edges.extend(constant_bindings(const_b, _constant_glue(meta), _display_names(meta)))
    edges.extend(_pathinput_bindings(meta))
    edges.extend(_selection_bindings(meta))
    edges.extend(_merge_bindings(meta))
    return compute_invocation_id(
        meta.get("__fn_hash") or "",
        as_table,
        _distribute_to(meta) or distribute,
        edges,
        across_variants=_across_variants(meta),
        iteration_level=_iteration_level(meta),
        function_name=meta.get("__fn"),
        path_outputs=_path_outputs(meta),
    )


def _merge_keys(meta: dict) -> dict[str, str]:
    """``{param: Merge.to_key()}`` for every Merge-fed argument in
    ``__inputs`` -- read by THE parser (``graph.parse_merge_spec``)."""
    from scidb.provenance.graph import parse_merge_spec

    return {
        param: val
        for param, val in _parse_json_dict(meta.get("__inputs")).items()
        if parse_merge_spec(val) is not None
    }


def _merge_bindings(meta: dict) -> list[Binding]:
    """The Merge edges of a call (one per Merge-fed argument), bound to the
    Merge's ``__merge__`` record. Part of identity, so a changed ``how``,
    name or constituent list is another invocation (docs/claude/merge-node.md).
    The constituents' own records are separate lineage edges under the same
    param (``scidb.run.merge_lineage``)."""
    return [
        Binding(param, compute_merge_record_id(key), None)
        for param, key in sorted(_merge_keys(meta).items())
    ]


def _selection_bindings(meta: dict) -> list[Binding]:
    """The edge a call's narrowing contributes (``__selection``, the axis as
    ``SelectionAxis.to_json``), or none. The ONE reader on the save side, so the
    stamped identity and the written edges cannot disagree."""
    from scidb.run.selection_axis import SELECTION_PARAM

    raw = meta.get("__selection")
    if not raw:
        return []
    return [Binding(SELECTION_PARAM, compute_selection_record_id(raw), None)]


def _across_variants(meta: dict) -> list[str]:
    """The params ``__across_variants`` names (pooled across every variant
    group), or ``[]``."""
    raw = meta.get("__across_variants")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw or "[]")
        except (json.JSONDecodeError, TypeError):
            raw = []
    return sorted(str(p) for p in (raw or []))


def _path_outputs(meta: dict) -> dict[str, str]:
    """``{param: PathOutput name}`` from ``__path_outputs`` (scidb.model.
    figure_identity), or ``{}``. The ONE save-side reader, so the invocation id,
    the cache key and the stored ``_invocation_path_output`` rows agree."""
    from scidb.model.figure_identity import PATH_OUTPUTS_KEY

    return {str(k): str(v) for k, v in _parse_json_dict(meta.get(PATH_OUTPUTS_KEY)).items()}


def _distribute_to(meta: dict) -> "str | None":
    """The stated distribute target (``__distribute_to``), or None. The ONE
    save-side reader, so the identity, the cache key and the stored
    ``_invocation.distribute_to`` column cannot disagree."""
    raw = meta.get("__distribute_to")
    return str(raw) if raw else None


def rename_run_scope_keys(duck, renames: dict) -> None:
    """Follow schema-key renames in the scopes runs were recorded in
    (``_run_scope``). Rows are only added (docs/claude/append-only-database.md):
    the old key's row stays, and reaches everywhere, as no location names it.
    The caller owns the transaction."""
    for old, new in renames.items():
        duck.execute(
            'INSERT INTO _run_scope (run_id, "key", "values") '
            'SELECT run_id, ?, "values" FROM _run_scope WHERE "key" = ? ON CONFLICT DO NOTHING',
            [new, old],
        )


def _iteration_level(meta: dict) -> "list[str] | None":
    """The schema keys the call iterated (``__level``, sorted: graph.level_term; ``[]`` =
    one call), or None when the meta carries none (a direct save). The ONE
    reader of ``__level`` on the save side, so the identity, the cache key and
    the stored column cannot disagree (docs/claude/iteration-level-identity.md).
    """
    if "__level" not in meta:
        return None
    raw = meta.get("__level")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw or "[]")
        except (json.JSONDecodeError, TypeError):
            raw = []
    return [str(k) for k in (raw or [])]


# ---------------------------------------------------------------------------
# Output record metadata lookup
# ---------------------------------------------------------------------------
def _fetch_record_meta(duck, rids: list[str]) -> dict[str, dict]:
    """``content_hash`` / ``schema_id`` / ``schema_version`` (from the ``_record``
    entity) + latest save ``timestamp`` (from the ``_record_save`` event log) per
    output record_id."""
    uniq = list(dict.fromkeys(rids))
    if not uniq:
        return {}
    placeholders = ", ".join(["?"] * len(uniq))
    rows = duck.fetchall(
        f"""
        SELECT r.record_id, r.content_hash, r.schema_id, r.schema_version,
               MAX(rs.timestamp) AS timestamp
        FROM _record r
        JOIN _record_save rs ON rs.record_id = r.record_id
        WHERE r.record_id IN ({placeholders})
        GROUP BY r.record_id, r.content_hash, r.schema_id, r.schema_version
        """,
        uniq,
    )
    return {
        r[0]: {
            "content_hash": r[1],
            "schema_id": r[2],
            "schema_version": r[3],
            "timestamp": r[4],
        }
        for r in rows
    }


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------
def _path_folders(path_input_specs: "dict[str, str]") -> "list[tuple[str, str]]":
    """``[(PathInput name, the real folder on this machine)]`` for the inputs
    read from outside the project folder (``_run_path_folder``)."""
    from scifor import PathInput

    out = []
    for spec in path_input_specs.values():
        pi = PathInput.from_spec(spec)
        folder = pi.data_folder()
        logger.info("[run] path input %s read from: %s", pi.name, pi.folder_text())
        if folder is not None:
            out.append((pi.name, folder))
    return out


def record_run(
    db,
    graph_records: list[GraphRecord],
    *,
    function_name: str,
    where_clause: str | None,
    glue_virtual: dict | None = None,
    glue_chains: dict | None = None,
    parameter_names: dict | None = None,
    path_input_specs: dict | None = None,
    output_types: "list[str] | None" = None,
    output_params: "list[str] | None" = None,
    run_id: "str | None" = None,
) -> str | None:
    """Write the bipartite graph for ``graph_records`` plus a fresh ``_run`` row.

    ``output_types``: the call's output variable types in ``outputs=`` order,
    recorded on ``_run_outputs`` (the one record of output order).
    ``output_params``: a MATLAB function's signature output names, position
    for position (``_run_outputs.output_params``); ``None`` for Python.
    ``run_id``: the run's id when its recorder already has one (it wrote the
    run's "started" row with it); otherwise a fresh one.

    ``path_input_specs`` is ``{argument: PathInput.to_spec()}`` — what each
    PathInput-fed argument's record STORES (template, root_folder, ...). The
    identity is the name in ``__inputs``; the spec rides beside it, like
    ``parameter_names``, because anything in the metadata would reach the
    record id. The stored spec is refreshed to this run's, so re-discovery
    looks where the files are now.

    Returns the ``run_id`` (or ``None`` if there was nothing to record).

    Idempotent for the graph (``ON CONFLICT DO NOTHING``); the ``_run`` /
    ``_run_invocation`` rows are always appended so the audit log captures this
    execution even when it reproduced existing invocations.

    ``glue_virtual`` / ``glue_chains`` add the glue hop: the consumer's
    bindings already point at virtual glue rids (``scidb.run.glue.fuse_glue``
    rewrote ``__record_id`` before Step 11), so the matching virtual ``_record``
    rows and their producing ``_invocation``s are written here. See
    :func:`_write_glue_nodes`.

    ``parameter_names`` (``{argument: declared Parameter or PathInput name}``,
    from :func:`scidb.model.parameter.declared_input_names`) is stamped on each
    CONSTANT or PathInput edge's ``declared_name`` so history can name the Parameter the
    canvas shows. Descriptive, not identity; the latest run's name wins on an
    edge an earlier run already wrote.
    """
    if not graph_records:
        return None
    parameter_names = dict(parameter_names or {})
    path_input_specs = dict(path_input_specs or {})

    import time

    from scidb.run.glue import CONSTANT_GLUE_KEY, PATHINPUT_GLUE_KEY
    from scidb.provenance.intent import parse_selector
    from scidb.model.log import Log

    timings: dict[str, float] = {}
    _t_start = time.perf_counter()

    duck = db._duck
    created_at = datetime.now().isoformat()
    _t = time.perf_counter()
    meta_map = _fetch_record_meta(duck, [g.record_id for g in graph_records])
    timings["1_meta_fetch"] = time.perf_counter() - _t
    _t_assemble = time.perf_counter()

    # Accumulators (deduped by key so we can ON CONFLICT DO NOTHING cheaply).
    entity_rows: dict[str, tuple] = {}  # record_id -> _record row
    constant_rows: dict[str, tuple] = {}  # record_id -> _constant row
    pathinput_spec_rows: dict[str, str] = {}  # PathInput record_id -> spec to store
    invocation_rows: dict[str, tuple] = {}  # invocation_id -> _invocation row
    input_edges: dict[
        tuple[str, str, str], str | None
    ] = {}  # (inv,param,rid) -> selector
    # (inv,param,rid) -> declared Parameter name, constant edges only
    declared_edges: dict[tuple[str, str, str], str] = {}
    # ``output_edges`` is the WORKING slot map used for collision-free assignment
    # (seeded below with already-COMMITTED edges so a cross-run save appends fresh
    # slots instead of colliding). ``run_output_edges`` is the subset actually
    # produced by THIS run — only those are inserted, so committed edges are never
    # rewritten (immutable: we append, never overwrite or exclude).
    output_edges: dict[tuple[str, int], str] = {}  # (inv_id, output_num) -> rid
    run_output_edges: dict[tuple[str, int], str] = {}
    seeded_invs: set[str] = set()  # inv_ids whose committed edges are loaded
    run_inv_ids: set[str] = set()
    # (inv, param) inputs pooled with no where= (``_invocation_pooled``). Written
    # even when the invocation already exists: a re-run of an older one gains it.
    pooled_rows: set[tuple[str, str]] = set()
    # (inv, param, name) of each named PathOutput (``_invocation_path_output``).
    path_output_rows: set[tuple[str, str, str]] = set()
    # param -> invocations whose Parameter-fed glue hop this run wrote
    constant_glue_hops: dict[str, int] = {}
    # param -> invocations whose PathInput-fed glue hop this run wrote
    pathinput_glue_hops: dict[str, int] = {}

    # Invocation-level memo. The whole assembly above (binding set, constant
    # hashing, invocation_id, invocation/input/constant rows) depends only on a
    # record's identity-determining meta — never on which output slot it is. A
    # distribute/flatten fan-out emits THOUSANDS of output records that all share
    # one invocation, so without this every one re-derives the identical id
    # (canonical_hash ×N + SHA): that recomputation was ~all of record_run's time
    # (22.9s for 14253 records → 1 invocation). The key is built from the raw
    # meta strings (no parse/hash), and two metas that match it provably produce
    # the same invocation_id, so the memo only ever collapses true duplicates.
    inv_cache: dict = {}
    # Per-invocation output-slot allocation state (see the output-edge block).
    inv_cursor: dict = {}  # inv_id -> next slot to try
    rid_slot: dict = {}  # (inv_id, record_id) -> assigned slot

    for g in graph_records:
        meta = g.meta

        # repr() every field that can be a live dict/list (e.g. __constants /
        # __inputs may arrive parsed, not as JSON strings) so the key is always
        # hashable. repr is deterministic for a given content+order, so
        # identical metas (a fan-out) share a key; any ordering difference only
        # costs a recompute (compute_invocation_id sorts bindings → same id).
        cache_key = (
            meta.get("__fn_hash"),
            tuple(sorted(tuple(b) for b in g.bindings)),
            repr(meta.get("__inputs")),
            repr(meta.get("__constants")),
            repr(meta.get("__display")),
            repr(meta.get("__path_outputs")),
            repr(meta.get(CONSTANT_GLUE_KEY)),
            repr(meta.get(PATHINPUT_GLUE_KEY)),
            repr(meta.get("__as_table")),
            bool(meta.get("__distribute", False)),
            tuple(_across_variants(meta)),
            tuple(_iteration_level(meta) or ()) if "__level" in meta else None,
            _distribute_to(meta),
            meta.get("__selection"),
        )
        inv_id = inv_cache.get(cache_key)
        if inv_id is None:
            fn_name = meta.get("__fn") or function_name or "unknown"
            fn_hash = meta.get("__fn_hash") or ""

            var_b = list(g.bindings)  # the typed edges the save path assembled
            const_b = _constant_bindings(meta)
            loadable_params = list(_parse_json_dict(meta.get("__inputs")).keys()) or [
                b.param for b in var_b
            ]
            as_table = _normalize_as_table(meta, loadable_params)
            distribute = bool(meta.get("__distribute", False))
            across_variants = _across_variants(meta)
            iteration_level = _iteration_level(meta)
            distribute_to = _distribute_to(meta)
            path_outputs = _path_outputs(meta)

            # Assemble the full binding set (variables + constants) and the
            # constant entity/value rows it implies; constants carry no selector.
            # A Parameter-fed glued constant binds its virtual glue record,
            # and its raw constant feeds the glue hop (glued_hops below).
            bindings: list[Binding] = list(var_b)
            const_glue = _constant_glue(meta)
            display_names = _display_names(meta)
            glued_hops: dict[str, tuple[str, str, dict]] = {}  # param -> (crid, vrid, entry)
            for param, value in const_b.items():
                # canonical_hash drives the record id too, so hash once and derive
                # the id from it instead of calling compute_constant_record_id
                # (which would re-hash the value).
                ch = canonical_hash(value)
                crid = constant_record_id_from_hash(ch)
                entry = const_glue.get(param)
                rid = constant_edge_rid(crid, entry)
                bindings.append(Binding(param, rid, constant_selector(param, display_names)))
                if entry:
                    glued_hops[param] = (crid, rid, entry)
                constant_rows[crid] = (
                    crid,
                    constant_value_repr(value),
                    constant_value_type(value),
                    ch,
                )
                entity_rows.setdefault(
                    crid, (crid, created_at, CONSTANT_TYPE, None, ch, None)
                )
            # PathInput-spec edges are identity too (`_pathinput_bindings`):
            # two files read by one function are two invocations.
            pathinput_b = _pathinput_bindings(meta)
            bindings.extend(pathinput_b)
            if pathinput_b:
                Log.debug(
                    f"[provenance] fn={fn_name}: {len(pathinput_b)} PathInput "
                    f"edge(s) folded into invocation "
                    f"{dict((b.param, b.rid) for b in pathinput_b)}"
                )
            merge_b = _merge_bindings(meta)
            bindings.extend(merge_b)
            merge_keys = _merge_keys(meta)
            for b in merge_b:
                key = merge_keys[b.param]
                ch = canonical_hash(key)
                constant_rows[b.rid] = (b.rid, key, MERGE_VALUE_TYPE, ch)
                entity_rows.setdefault(
                    b.rid, (b.rid, created_at, MERGE_TYPE, None, ch, None)
                )
            if merge_b:
                Log.debug(
                    f"[provenance] fn={fn_name}: Merge edge(s) "
                    f"{dict((b.param, b.rid) for b in merge_b)}"
                )
            selection_b = _selection_bindings(meta)
            bindings.extend(selection_b)
            for b in selection_b:
                raw = meta["__selection"]
                ch = canonical_hash(raw)
                constant_rows[b.rid] = (b.rid, raw, SELECTION_VALUE_TYPE, ch)
                entity_rows.setdefault(
                    b.rid, (b.rid, created_at, SELECTION_TYPE, None, ch, None)
                )

            # Identity — the same recipe as `invocation_identity`, spelled with
            # the constant hashes already in hand. The save path stamped ITS
            # answer into the record's version keys (`__invocation_id`), and a
            # graph that disagreed with the record's own identity would be a
            # bug of exactly the class this check exists to catch, so it is a
            # hard error rather than a warning.
            inv_id = compute_invocation_id(
                meta.get("__fn_hash") or "",
                as_table,
                distribute_to or distribute,
                bindings,
                across_variants=across_variants,
                iteration_level=iteration_level,
                function_name=meta.get("__fn"),
                path_outputs=path_outputs,
            )
            stamped = g.invocation_id or meta.get("__invocation_id")
            if stamped and stamped != inv_id:
                raise RuntimeError(
                    f"identity drift for {fn_name} record {g.record_id}: the save "
                    f"stamped invocation {stamped} but the edges it handed over "
                    f"compute {inv_id} — {len(var_b)} variable edge(s) "
                    f"{sorted((b.param, b.rid[:8]) for b in var_b)}, constants "
                    f"{sorted(const_b)}. The record and the graph would name "
                    f"different invocations; nothing was written."
                )
            # Which params ran once per column, DERIVED from the edges'
            # selectors rather than carried separately — one source of truth,
            # so the column can never disagree with the selector it describes.
            # Descriptive only: `iterate` is already inside the selector that
            # compute_invocation_id folds in, so recording it again as an
            # identity term would count the same fact twice.
            for_columns = sorted(
                {
                    b.param
                    for b in var_b
                    if (parse_selector(b.selector) or {}).get("iterate")
                }
            )
            # Store NULL (not []) for "no aggregation" — avoids empty-list bind
            # ambiguity on the VARCHAR[] column; identity hashing treats them alike.
            invocation_rows[inv_id] = (
                inv_id,
                fn_name,
                fn_hash,
                as_table or None,
                distribute,
                for_columns or None,
                across_variants or None,
                iteration_level,
                distribute_to,
                None,  # glue_whole_table: glue hops only
            )
            for b in bindings:
                input_edges[(inv_id, b.param, b.rid)] = b.selector
            pooled_rows.update((inv_id, str(p)) for p in g.pooled_params)
            path_output_rows.update((inv_id, p, n) for p, n in path_outputs.items())
            if path_outputs:
                logger.debug("[figure] fn=%s: invocation %s writes %s", fn_name, inv_id, path_outputs)
            for param in const_b:
                declared = parameter_names.get(param)
                if param in glued_hops:
                    # The Parameter's name goes on the edge that carries its
                    # RAW value — the glue hop's input — never on the
                    # consumer's edge, which carries the glue's output.
                    constant_glue_hops[param] = constant_glue_hops.get(param, 0) + 1
                    crid, vrid, entry = glued_hops[param]
                    _write_head_glue_hop(
                        param,
                        crid,
                        vrid,
                        entry["chain"],
                        entry["glued"],
                        record_type=CONSTANT_GLUE_TYPE,
                        head="Parameter" if declared else "constant",
                        names=_parse_json_dict(meta.get("__glue")).get(param) or [],
                        declared=declared,
                        fn_name=fn_name,
                        created_at=created_at,
                        entity_rows=entity_rows,
                        invocation_rows=invocation_rows,
                        input_edges=input_edges,
                        declared_edges=declared_edges,
                        run_output_edges=run_output_edges,
                        run_inv_ids=run_inv_ids,
                        extras=_parse_json_dict(meta.get("__glue_extras")).get(param),
                        constant_rows=constant_rows,
                    )
                elif declared:
                    crid = next(b.rid for b in bindings if b.param == param)
                    declared_edges[(inv_id, param, crid)] = declared

            # PathInput records: ONE per name (the identity key), distinctly
            # typed so variant queries can surface them. The stored value is
            # the full SPEC (template, root_folder, ...) the run actually used,
            # for display and re-discovery — never hashed. Their edges were
            # written with `bindings` above — they are part of identity.
            pi_glue = _pathinput_glue(meta)
            for param, key in _pathinput_specs(meta).items():
                prid = compute_pathinput_record_id(key)
                spec = path_input_specs.get(param) or key
                ch = canonical_hash(key)
                constant_rows[prid] = (prid, spec, PATHINPUT_VALUE_TYPE, ch)
                pathinput_spec_rows[prid] = spec
                entity_rows.setdefault(
                    prid, (prid, created_at, PATHINPUT_TYPE, None, ch, None)
                )
                # Which DECLARED PathInput fed this argument — what groups
                # PathInput-fed steps, on the canvas and in `scidb graph`
                # alike (cleanup-audit F38). Same column as a Parameter's.
                # A PathInput's declared name IS its identity (the key's
                # name), so the key is the one owner. ``parameter_names``
                # names ONE declaration per argument and so cannot speak for
                # an EachOf of differently named PathInputs on one argument
                # (2026-10-20): each arm records its own name.
                declared = _pathinput_name(key) or parameter_names.get(param)
                given = parameter_names.get(param)
                if given and declared and given != declared:
                    logger.info(
                        "[provenance] fn=%s: argument '%s' recorded as PathInput "
                        "'%s' (its own name), not '%s' from parameter_names",
                        fn_name,
                        param,
                        declared,
                        given,
                    )
                pi_entry = pi_glue.get(param)
                if pi_entry:
                    # PathInput-fed glue: the consumer's edge binds the
                    # virtual record (pathinput_edge_rid, already in
                    # `bindings`); the PathInput record feeds the hop, and
                    # its declared name goes on THAT edge.
                    from scidb.run.glue import PATHINPUT_GLUE_SLOT

                    pathinput_glue_hops[param] = pathinput_glue_hops.get(param, 0) + 1
                    _write_head_glue_hop(
                        param,
                        prid,
                        pathinput_edge_rid(prid, pi_entry),
                        pi_entry["chain"],
                        PATHINPUT_GLUE_SLOT,
                        record_type=PATHINPUT_GLUE_TYPE,
                        head="PathInput",
                        names=_parse_json_dict(meta.get("__glue")).get(param) or [],
                        declared=declared,
                        fn_name=fn_name,
                        created_at=created_at,
                        entity_rows=entity_rows,
                        invocation_rows=invocation_rows,
                        input_edges=input_edges,
                        declared_edges=declared_edges,
                        run_output_edges=run_output_edges,
                        run_inv_ids=run_inv_ids,
                        extras=_parse_json_dict(meta.get("__glue_extras")).get(param),
                        constant_rows=constant_rows,
                    )
                elif declared:
                    declared_edges[(inv_id, param, prid)] = declared

            inv_cache[cache_key] = inv_id

        # Fix B (immutable cross-run slot assignment): the first time this run
        # touches an invocation, load its already-COMMITTED output slots into the
        # working state. New output records then probe past them and take the next
        # FREE output_num (append) instead of colliding on the
        # (invocation_id, output_num) PK and being silently dropped/orphaned — the
        # cause of the cross-run orphans when a deterministic for_each is invoked
        # again (e.g. a second PathInput over disjoint locations, sharing one
        # invocation_id). Nothing committed is overwritten or excluded; the slot
        # range simply grows. An idempotent re-save (same record_id) recognises its
        # committed slot via ``rid_slot`` and re-inserts the identical edge (a
        # DO NOTHING no-op).
        if inv_id not in seeded_invs:
            seeded_invs.add(inv_id)
            for _onum, _orid in duck.fetchall(
                "SELECT output_num, output_record_id FROM _invocation_output "
                "WHERE invocation_id = ?",
                [inv_id],
            ):
                output_edges.setdefault((inv_id, _onum), _orid)
                rid_slot.setdefault((inv_id, _orid), _onum)
                if _onum + 1 > inv_cursor.get(inv_id, 0):
                    inv_cursor[inv_id] = _onum + 1

        # Output edge. One call can emit MANY records that share an invocation
        # and arrive with the same nominal output_num — notably flatten/distribute
        # modes (a returned DataFrame spread into one record per row). They are
        # genuinely distinct outputs, so assign each the next free output_num for
        # this invocation rather than colliding on the _invocation_output PK. The
        # order is the deterministic collection (row) order, so re-runs reproduce
        # the same assignment. An idempotent re-save (same record_id) is not a
        # collision and keeps its slot.
        #
        # A monotonic per-invocation cursor makes this O(1) amortized: a big
        # distribute fan-out shares one base output_num, so probing from
        # g.output_num every time was O(n²). The cursor skips already-filled
        # slots; the while-loop only ever runs for interleaved multi-output bases,
        # so uniqueness/idempotency are preserved while the common path stays flat.
        existing = rid_slot.get((inv_id, g.record_id))
        if existing is not None:
            okey = (inv_id, existing)  # idempotent re-save keeps its slot
        else:
            n = max(g.output_num, inv_cursor.get(inv_id, 0))
            while (inv_id, n) in output_edges and output_edges[
                (inv_id, n)
            ] != g.record_id:
                n += 1
            okey = (inv_id, n)
            inv_cursor[inv_id] = n + 1
            rid_slot[(inv_id, g.record_id)] = n
        output_edges[okey] = g.record_id
        run_output_edges[okey] = g.record_id  # only this run's edges are inserted
        run_inv_ids.add(inv_id)

        # Output entity row (pull content_hash/schema_id from _record + latest save ts).
        cm = meta_map.get(g.record_id, {})
        entity_rows[g.record_id] = (
            g.record_id,
            cm.get("timestamp") or created_at,
            g.type_name,
            cm.get("schema_id"),
            cm.get("content_hash"),
            cm.get("schema_version")
            if cm.get("schema_version") is not None
            else g.schema_version,
        )

    timings["2_assemble_loop"] = time.perf_counter() - _t_assemble

    # Virtual glue nodes: the data is not saved, but the provenance node is.
    _t_glue = time.perf_counter()
    _write_glue_nodes(
        duck,
        created_at,
        glue_virtual or {},
        glue_chains or {},
        entity_rows,
        invocation_rows,
        input_edges,
        run_output_edges,
        run_inv_ids,
        constant_rows,
    )
    timings["2b_glue_nodes"] = time.perf_counter() - _t_glue

    # The run's own id when it has one (RunRecorder.start minted it for the
    # run's "started" row, scidb.provenance.run_lifecycle), so the _run,
    # _run_summary and _run_event rows of one run join on it.
    run_id = run_id or generate_run_id()
    # constant_rows holds two kinds of input record: real constants and
    # PathInput specs (both are non-variable inputs, stored the same way and
    # distinguished by their value type). Count them apart — reporting a
    # PathInput-only run as "1 constant(s)" reads as a constant having leaked
    # into a run whose ``__constants`` was empty.
    pathinput_row_count = sum(
        1 for row in constant_rows.values() if row[2] == PATHINPUT_VALUE_TYPE
    )
    selection_row_count = sum(
        1 for row in constant_rows.values() if row[2] == SELECTION_VALUE_TYPE
    )
    constant_row_count = len(constant_rows) - pathinput_row_count - selection_row_count
    logger.debug(
        "record_run: run_id=%s fn=%s records=%d invocations=%d constants=%d "
        "pathinput_specs=%d edges_in=%d",
        run_id,
        function_name,
        len(graph_records),
        len(invocation_rows),
        constant_row_count,
        pathinput_row_count,
        len(input_edges),
    )
    # The argument -> Parameter naming this run recorded (cleanup-audit B1).
    # INFO: it is the one line that says why the canvas does, or does not,
    # draw a second Parameter node after a run.
    if parameter_names:
        renamed = {a: d for a, d in sorted(parameter_names.items()) if a != d}
        n_pathinput = sum(1 for (_i, _p, rid) in declared_edges if rid in constant_rows
                          and constant_rows[rid][2] == PATHINPUT_VALUE_TYPE)
        Log.info(
            f"[provenance] fn={function_name}: {len(declared_edges) - n_pathinput} "
            f"constant edge(s) named by declared Parameter, {n_pathinput} "
            f"PathInput edge(s) named by declared PathInput; argument->declared "
            f"{renamed or 'all same-named'}"
        )
    # The Parameter-fed glue hops (docs/claude/free-code-glue-nodes.md §1):
    # INFO, because it is the line that says why the Parameter keeps its
    # declared value and the canvas draws Parameter -> glue -> function.
    if constant_glue_hops:
        Log.info(
            f"[provenance] fn={function_name}: Parameter-fed glue recorded as a "
            f"history hop for {dict(sorted(constant_glue_hops.items()))} "
            f"invocation(s) per param — the raw value names the Parameter, the "
            f"function's edge binds the virtual glue record"
        )
    if pathinput_glue_hops:
        Log.info(
            f"[provenance] fn={function_name}: PathInput-fed glue recorded as a "
            f"history hop for {dict(sorted(pathinput_glue_hops.items()))} "
            f"invocation(s) per param — the function's edge binds the virtual "
            f"glue record, the PathInput feeds the hop"
        )
    _log_moved_path_inputs(duck, pathinput_spec_rows)
    _t_commit = time.perf_counter()
    _commit_graph(
        duck,
        run_id,
        created_at,
        function_name,
        where_clause,
        entity_rows,
        constant_rows,
        invocation_rows,
        input_edges,
        run_output_edges,
        run_inv_ids,
        timings=timings,
        declared_edges=declared_edges,
        pathinput_spec_rows=pathinput_spec_rows,
        output_types=output_types,
        output_params=output_params,
        pooled_rows=pooled_rows,
        path_output_rows=path_output_rows,
        path_folders=_path_folders(path_input_specs),
    )
    timings["3_commit"] = time.perf_counter() - _t_commit
    timings["total"] = time.perf_counter() - _t_start

    # Phase breakdown at INFO, not DEBUG. 67.1s for 419 records / 1 invocation
    # (2026-09-13) is ~100x worse per record than this function's own documented
    # optimized case (22.9s for 14253 records -> 1 invocation, see the inv_cache
    # comment above), and a single total cannot say whether that is the meta
    # fetch, the assemble loop, or the commit.
    Log.timings(
        f"record_run(fn={function_name})",
        timings,
        extra=(
            f"{len(graph_records)} record(s), {len(invocation_rows)} invocation(s), "
            f"{constant_row_count} constant(s), "
            f"{pathinput_row_count} PathInput spec(s), "
            f"{len(input_edges)} input edge(s)"
        ),
    )
    return run_id


def _add_glue_hop(
    *,
    record_type: str,
    virtual_rid: str,
    schema_id: Any,
    inv_id: str,
    display: str,
    chain_hash: str,
    source_rid: str,
    created_at: str,
    entity_rows: dict,
    invocation_rows: dict,
    input_edges: dict,
    run_output_edges: dict,
    run_inv_ids: set,
    extras: "dict | None" = None,
    constant_rows: "dict | None" = None,
    whole_table: "bool | None" = None,
) -> None:
    """The rows of ONE glue hop — ``source --(inv, 'input')--> inv -->
    virtual`` — THE one writer of their shapes, for both heads
    (:func:`_write_glue_nodes` for a variable, :func:`_write_head_glue_hop`
    for a Parameter), so a column change cannot reach one and miss the other.

    * one ``_record`` row of ``record_type`` (``GLUE_TYPE`` /
      ``CONSTANT_GLUE_TYPE``) — no ``_record_save`` row and no data, so never
      loadable, never "latest", never in ``scidb report``;
    * one ``_invocation`` named after the chain (``glue_a > glue_b``) with the
      chain hash as its ``function_hash``, full width (a glue hop has no
      level, so NULL);
    * its input edge (source → glue) and output edge (glue → virtual);
    * one ``__constant__`` record and edge per **extra input**
      (``extras`` = ``{glue name: {argument: value}}``, ``glue.chain_extras``),
      on ``graph.glue_extra_param(glue, argument)``. These are what the
      backward readers rebuild ``__glue_extras`` from (``query.call_site_cfg``);
      identity does not need them (the extras are already in ``chain_hash``).
    * ``whole_table`` — the ``_invocation.glue_whole_table`` column: whether a
      variable-headed chain read the whole loaded table, which decides the
      virtual rid's set signature (``glue.glue_set_signature``). Node-state
      prediction reads it back (``query._glue_virtualize``). NULL for the
      Parameter- and PathInput-headed hops, whose ids use no set signature.
    """
    from scidb.provenance.graph import GLUE_INPUT_PARAM, glue_extra_param

    entity_rows.setdefault(
        virtual_rid,
        (virtual_rid, created_at, record_type, schema_id, None, None),
    )
    invocation_rows.setdefault(
        inv_id,
        (inv_id, display, chain_hash, None, False, None, None, None, None, whole_table),
    )
    input_edges.setdefault((inv_id, GLUE_INPUT_PARAM, source_rid), None)
    run_output_edges.setdefault((inv_id, 0), virtual_rid)
    run_inv_ids.add(inv_id)
    for glue_name, args in sorted((extras or {}).items()):
        for arg, value in sorted((args or {}).items()):
            ch = canonical_hash(value)
            crid = constant_record_id_from_hash(ch)
            if constant_rows is not None:
                constant_rows[crid] = (
                    crid,
                    constant_value_repr(value),
                    constant_value_type(value),
                    ch,
                )
            entity_rows.setdefault(
                crid, (crid, created_at, CONSTANT_TYPE, None, ch, None)
            )
            input_edges.setdefault(
                (inv_id, glue_extra_param(glue_name, arg), crid), None
            )


def _write_head_glue_hop(
    param: str,
    source_rid: str,
    virtual_rid: str,
    chain_hash: str,
    slot: str,
    *,
    record_type: str,
    head: str,
    names: list,
    declared: "str | None",
    fn_name: str,
    created_at: str,
    entity_rows: dict,
    invocation_rows: dict,
    input_edges: dict,
    declared_edges: dict,
    run_output_edges: dict,
    run_inv_ids: set,
    extras: "dict | None" = None,
    constant_rows: "dict | None" = None,
) -> str:
    """Add the history hop of one glue chain headed by a NON-variable input,
    returning the glue invocation's id:

        constant(raw) --(glue_inv, 'input')--> glue_inv --> __constant_glue__
        __pathinput__ --(glue_inv, 'input')--> glue_inv --> __pathinput_glue__

    The constant/PathInput-head twin of :func:`_write_glue_nodes` (same row
    writer, :func:`_add_glue_hop`). ``slot`` is the third component of the
    virtual record's id (the glued value's hash for a constant,
    ``glue.PATHINPUT_GLUE_SLOT`` for a PathInput). The virtual record has no
    schema location (neither head has one). The declared Parameter/PathInput
    name is stamped on the hop's INPUT edge — the one carrying the declared
    thing — so history names it with what it was declared as.
    """
    from scidb.model.log import Log
    from scidb.provenance.graph import GLUE_INPUT_PARAM, compute_glue_invocation_id
    from scidb.provenance.query import GLUE_NAME_SEPARATOR

    display = GLUE_NAME_SEPARATOR.join(str(n) for n in names) or "glue"
    glue_inv = compute_glue_invocation_id(chain_hash, source_rid, slot)
    _add_glue_hop(
        record_type=record_type,
        virtual_rid=virtual_rid,
        schema_id=None,
        inv_id=glue_inv,
        display=display,
        chain_hash=chain_hash,
        source_rid=source_rid,
        created_at=created_at,
        entity_rows=entity_rows,
        invocation_rows=invocation_rows,
        input_edges=input_edges,
        run_output_edges=run_output_edges,
        run_inv_ids=run_inv_ids,
        extras=extras,
        constant_rows=constant_rows,
    )
    if declared:
        declared_edges[(glue_inv, GLUE_INPUT_PARAM, source_rid)] = declared
    # DEBUG per hop (one per invocation — thousands on a big run); record_run
    # logs the INFO summary.
    Log.debug(
        f"[provenance] fn={fn_name}: param '{param}' <- glue [{display}] <- "
        f"{head}{' ' + repr(declared) if declared else ''} "
        f"(source {source_rid[:12]}, virtual {virtual_rid[:12]}, slot {slot})"
    )
    return glue_inv


def _write_glue_nodes(
    duck,
    created_at: str,
    glue_virtual: dict,
    glue_chains: dict,
    entity_rows: dict,
    invocation_rows: dict,
    input_edges: dict,
    run_output_edges: dict,
    run_inv_ids: set,
    constant_rows: "dict | None" = None,
) -> None:
    """Add the virtual glue records + their invocations and edges.

    **The data is not saved, but the provenance node is.** For each input
    record flowing through a glue chain this writes one hop
    (:func:`_add_glue_hop`): a ``__glue__`` record at the same ``schema_id``
    as the record it reshapes, the glue invocation, and its two edges.

    The consuming function's edges already point at the virtual rid, so
    ``invocation_id``, ``skip_computed`` staleness, ``upstream_provenance``'s
    BFS and node state all traverse **one extra hop with no special-casing**,
    and the pipeline reads honestly as ``RawEMG → glue_drop_baseline →
    analyze_emg``.

    Cost is ~4 metadata rows per (glue chain, input record) and zero data bytes.
    """
    if not glue_virtual:
        return

    from scidb.model.log import Log
    from scidb.provenance.graph import GLUE_TYPE, compute_glue_invocation_id
    from scidb.provenance.query import GLUE_NAME_SEPARATOR
    from scidb.run.glue import chain_extras, chain_whole_table

    # schema_id of each source record — the virtual record sits at the same
    # schema location, so upstream_provenance and node state line up.
    source_rids = sorted(
        {src for _ch, _sig, mapping in glue_virtual.values() for src in mapping}
    )
    schema_by_rid: dict[str, Any] = {}
    if source_rids:
        placeholders = ", ".join(["?"] * len(source_rids))
        for rid, sid in duck.fetchall(
            f"SELECT record_id, schema_id FROM _record "
            f"WHERE record_id IN ({placeholders})",
            source_rids,
        ):
            schema_by_rid[rid] = sid

    n_records = 0
    for param, (chain_h, set_sig, mapping) in sorted(glue_virtual.items()):
        chain = glue_chains.get(param) or []
        extras = chain_extras(chain)
        whole_table = chain_whole_table(chain)
        Log.debug(
            f"[glue] '{param}': hop chain_hash={chain_h} whole_table={whole_table} "
            f"set_signature={set_sig} over {len(mapping)} record(s)"
        )
        display = (
            GLUE_NAME_SEPARATOR.join(getattr(s, "name", "glue") for s in chain)
            or "glue"
        )
        for src_rid, virt_rid in sorted(mapping.items()):
            _add_glue_hop(
                record_type=GLUE_TYPE,
                virtual_rid=virt_rid,
                schema_id=schema_by_rid.get(src_rid),
                inv_id=compute_glue_invocation_id(chain_h, src_rid, set_sig),
                display=display,
                chain_hash=chain_h,
                source_rid=src_rid,
                created_at=created_at,
                entity_rows=entity_rows,
                invocation_rows=invocation_rows,
                input_edges=input_edges,
                run_output_edges=run_output_edges,
                run_inv_ids=run_inv_ids,
                extras=extras,
                constant_rows=constant_rows,
                whole_table=whole_table,
            )
            n_records += 1

    Log.debug(
        f"[glue] wrote {n_records} virtual record(s) across "
        f"{len(glue_virtual)} glued param(s)"
    )


def _append_pathinput_specs(duck, pathinput_spec_rows: dict[str, str]) -> int:
    """Append each PathInput's spec (``{record_id: spec}``) to the
    ``_pathinput_spec`` log; an unchanged spec appends nothing. Returns rows
    appended."""
    from sciduckdb import append_log

    from scidb.store import tables

    appended = append_log.append(
        duck,
        tables.PATHINPUT_SPEC.log,
        [{"record_id": rid, "value_repr": spec} for rid, spec in pathinput_spec_rows.items()],
    )
    logger.debug(
        "[provenance] _pathinput_spec: %d spec(s) offered, %d appended (changed)",
        len(pathinput_spec_rows), appended,
    )
    return appended


def _append_changed_declared_names(duck, declared_edges: dict) -> int:
    """Append to ``_invocation_input_name`` each edge whose current declared
    name (``_invocation_input_current``) differs from this run's
    (``{(invocation_id, param_name, input_record_id): name}``). An edge this
    run just wrote already carries its name, so only a renamed edge an
    earlier run wrote is appended. One read over this run's invocations.
    Returns rows appended."""
    from sciduckdb import append_log

    from scidb.store import tables

    inv_ids = sorted({inv for inv, _, _ in declared_edges})
    # One list parameter, not chunks of 900 placeholders: ~4x faster for
    # 2000 invocations (A6 timing, 2026-12-08).
    current = {
        (inv, param, rid): name
        for inv, param, rid, name in duck.fetchall(
            "SELECT invocation_id, param_name, input_record_id, declared_name "
            "FROM _invocation_input_current "
            "WHERE invocation_id IN (SELECT unnest(?::VARCHAR[]))",
            [inv_ids],
        )
    }
    changed = [
        {"invocation_id": inv, "param_name": param, "input_record_id": rid, "declared_name": name}
        for (inv, param, rid), name in declared_edges.items()
        if current.get((inv, param, rid), name) != name
    ]
    appended = append_log.append(duck, tables.INVOCATION_INPUT_NAME.log, changed) if changed else 0
    logger.debug(
        "[provenance] _invocation_input_name: %d edge name(s) checked, %d renamed, "
        "%d appended",
        len(declared_edges), len(changed), appended,
    )
    if appended:
        logger.info(
            "[provenance] %d existing edge(s) renamed by this run's declared names, "
            "e.g. %s",
            appended,
            [(c["param_name"], c["declared_name"]) for c in changed[:3]],
        )
    return appended


def _log_replaced(duck, run_id: str) -> None:
    """Say which older results this run just put out of date by running with
    other run options. A WARNING when the run had no Within and replaced
    results saved within one (one tab's run hiding another tab's), or results
    at key values it saved nothing at (``for_each(..., task=["STS"])`` put
    every 6MWT result out of date; user decision D2, 2026-12-26)."""
    from scidb.provenance import query as pq

    newly = pq.newly_replaced_by(duck, run_id)
    for replaced in pq.run_option_replacements(duck, newly) if newly else ():
        others = [s for s in replaced.old_scopes if s]
        elsewhere = {} if replaced.scope else pq.replaced_elsewhere(duck, run_id, replaced.record_ids)
        for key, (here, there) in elsewhere.items():
            shown = ", ".join(there[:5]) + (f" and {len(there) - 5} more" if len(there) > 5 else "")
            logger.warning(
                "[replaced] run %s saved only at %s = %s, but had no Within, so results at %s = %s are now "
                "out of date too. To keep them, run each part inside scidb.within_key_scope({%r: %r}).",
                run_id, key, ", ".join(here[:5]), key, shown, key, here[:5],
            )
        if others and not replaced.scope:
            logger.warning(
                "[replaced] run %s had no Within but replaced results saved within %s: %s",
                run_id, " / ".join(others), replaced,
            )
        else:
            logger.info("[replaced] %s", replaced)


def _commit_graph(
    duck,
    run_id,
    created_at,
    function_name,
    where_clause,
    entity_rows,
    constant_rows,
    invocation_rows,
    input_edges,
    run_output_edges,
    run_inv_ids,
    timings: dict | None = None,
    declared_edges: dict | None = None,
    pathinput_spec_rows: dict | None = None,
    output_types: "list[str] | None" = None,
    output_params: "list[str] | None" = None,
    pooled_rows: "set[tuple[str, str]] | None" = None,
    path_output_rows: "set[tuple[str, str, str]] | None" = None,
    path_folders: "list[tuple[str, str]] | None" = None,
) -> None:
    """Transactionally insert the assembled graph rows + the append-only run.

    ``output_types``: the run's ``outputs=`` order, written to
    ``_run_outputs`` beside the ``_run`` row.

    Used by :func:`record_run` (the for_each save path). All graph inserts are
    idempotent (``ON CONFLICT DO NOTHING``); the ``_run`` row is always appended.
    ``timings`` (optional) receives per-table elapsed times for diagnostics.
    """
    import time as _time

    timings = timings if timings is not None else {}
    declared_edges = declared_edges or {}

    def _timed(label, fn):
        _t = _time.perf_counter()
        fn()
        timings[label] = _time.perf_counter() - _t

    # Re-entrant: inside a for_each save this joins the call's one
    # transaction, so the graph commits with the data rows it describes.
    with duck.transaction(f"record_run({run_id})"):
        # Bulk vectorized inserts (see SciDuck.bulk_insert): per-row executemany
        # against these PK/composite-PK tables scaled to ~hundreds of seconds for
        # a for_each over thousands of records.
        _timed(
            "3a_record",
            lambda: duck.bulk_insert(
                "_record",
                (
                    "record_id",
                    "created_at",
                    "type",
                    "schema_id",
                    "content_hash",
                    "schema_version",
                ),
                entity_rows.values(),
                conflict_cols=["record_id"],
            ),
        )
        _timed(
            "3b_constant",
            lambda: duck.bulk_insert(
                "_constant",
                ("record_id", "value_repr", "value_type", "content_hash"),
                constant_rows.values(),
                conflict_cols=["record_id"],
            ),
        )
        # A PathInput's record is keyed by its NAME, so a run over moved files
        # hits the existing row (DO NOTHING above; _constant is write-once);
        # the spec it used is appended to the _pathinput_spec log
        # (append-if-changed), so display and re-discovery follow the files
        # (_constant_current) and the old spec stays in the history.
        if pathinput_spec_rows:
            _timed(
                "3b_pathinput_spec",
                lambda: _append_pathinput_specs(duck, pathinput_spec_rows),
            )
        _timed(
            "3c_invocation",
            lambda: duck.bulk_insert(
                "_invocation",
                (
                    "invocation_id",
                    "function_name",
                    "function_hash",
                    "as_table",
                    "distribute",
                    "for_columns",
                    "across_variants",
                    "iteration_level",
                    "distribute_to",
                    "glue_whole_table",
                ),
                invocation_rows.values(),
                conflict_cols=["invocation_id"],
            ),
        )
        if pooled_rows:
            _timed(
                "3c_invocation_pooled",
                lambda: duck.bulk_insert(
                    "_invocation_pooled",
                    ("invocation_id", "param_name"),
                    sorted(pooled_rows),
                    conflict_cols=["invocation_id", "param_name"],
                ),
            )
        if path_output_rows:
            _timed(
                "3c_invocation_path_output",
                lambda: duck.bulk_insert(
                    "_invocation_path_output",
                    ("invocation_id", "param_name", "name"),
                    sorted(path_output_rows),
                    conflict_cols=["invocation_id", "param_name"],
                ),
            )
        _timed(
            "3d_invocation_input",
            lambda: duck.bulk_insert(
                "_invocation_input",
                (
                    "invocation_id",
                    "param_name",
                    "input_record_id",
                    "selector",
                    "declared_name",
                ),
                [
                    (inv, param, rid, sel, declared_edges.get((inv, param, rid)))
                    for (inv, param, rid), sel in input_edges.items()
                ],
                conflict_cols=["invocation_id", "param_name", "input_record_id"],
            ),
        )
        # An edge an EARLIER run wrote keeps its row (DO NOTHING above;
        # _invocation_input is write-once), so a changed declared name is
        # appended to the _invocation_input_name log: the latest run's naming
        # is the one the canvas shows (_invocation_input_current).
        if declared_edges:
            _timed(
                "declared_names",
                lambda: _append_changed_declared_names(duck, declared_edges),
            )
        # Invariant check (Fix B): with cross-run slot seeding, a NEW output record
        # is always assigned a FREE output_num, so an incoming edge must never
        # collide with a committed slot pointing at a DIFFERENT record_id. The only
        # legitimate "conflict" below is an idempotent re-insert of an IDENTICAL
        # edge (same record_id), which DO NOTHING no-ops. If a true collision is
        # seen here it means slot seeding failed (a Fix-B regression) and a record
        # would be orphaned — so warn loudly rather than dropping silently.
        if run_output_edges and run_inv_ids:
            from scidb.model.log import Log

            _inv_list = list(run_inv_ids)
            _ph = ", ".join(["?"] * len(_inv_list))
            _existing = {
                (row[0], row[1]): row[2]
                for row in duck.fetchall(
                    f"SELECT invocation_id, output_num, output_record_id "
                    f"FROM _invocation_output WHERE invocation_id IN ({_ph})",
                    _inv_list,
                )
            }
            _dropped = [
                (inv, onum, rid, _existing[(inv, onum)])
                for (inv, onum), rid in run_output_edges.items()
                if (inv, onum) in _existing and _existing[(inv, onum)] != rid
            ]
            if _dropped:
                _samp = "; ".join(
                    f"(inv={i[:8]}…, output_num={o}): new={n[:8]}… vs committed={k[:8]}…"
                    for i, o, n, k in _dropped[:5]
                )
                Log.warn(
                    f"[provenance] INVARIANT VIOLATION: {len(_dropped)} output edge(s) "
                    f"collide with a committed slot at a DIFFERENT record_id and would "
                    f"be dropped (orphaning those records). Cross-run slot seeding "
                    f"(Fix B) should have assigned them fresh output_nums — this "
                    f"indicates a regression. Examples: {_samp}"
                )

        _timed(
            "3e_invocation_output",
            lambda: duck.bulk_insert(
                "_invocation_output",
                ("invocation_id", "output_num", "output_record_id"),
                [(inv, onum, rid) for (inv, onum), rid in run_output_edges.items()],
                conflict_cols=["invocation_id", "output_num"],
            ),
        )
        # `origin` is ambient (scidb.provenance.intent.current_origin): set by whoever
        # started the run, read here by the one place that records it.
        from scidb.provenance.intent import current_origin, current_step

        duck.execute(
            "INSERT INTO _run (run_id, timestamp, function_name, "
            "where_clause, origin) VALUES (?, ?, ?, ?, ?)",
            [run_id, created_at, function_name, where_clause, current_origin()],
        )
        # The step name, when the call gave one (for_each(step=...)).
        step = current_step()
        if step:
            duck.execute(
                "INSERT INTO _run_step (run_id, step) VALUES (?, ?) "
                "ON CONFLICT (run_id) DO NOTHING",
                [run_id, step],
            )
            logger.info("run %s of %s recorded as step %r", run_id, function_name, step)
        for name, folder in path_folders or ():
            duck.execute(
                "INSERT INTO _run_path_folder (run_id, path_input, folder) VALUES (?, ?, ?) "
                "ON CONFLICT DO NOTHING",
                [run_id, name, folder],
            )
        # The key scope it ran in: what it may replace (scidb_run_option_stale).
        from scidb.store import key_scope

        scope = key_scope.current()
        if scope:
            for key, values in scope.items():
                duck.execute(
                    'INSERT INTO _run_scope (run_id, "key", "values") VALUES (?, ?, ?)',
                    [run_id, key, sorted(values)],
                )
            logger.info(
                "run %s of %s recorded within %s: it replaces older results only there",
                run_id, function_name, key_scope.describe(scope),
            )
        else:
            logger.info(
                "run %s of %s recorded with no Within: it replaces older results everywhere",
                run_id, function_name,
            )
        if output_types:
            duck.execute(
                "INSERT INTO _run_outputs (run_id, outputs, output_params) VALUES (?, ?, ?) "
                "ON CONFLICT (run_id) DO NOTHING",
                [
                    run_id,
                    [str(t) for t in output_types],
                    [str(p) for p in output_params] if output_params else None,
                ],
            )
            logger.info(
                "run %s of %s wrote outputs in order %s%s",
                run_id,
                function_name,
                list(output_types),
                f" from signature outputs {list(output_params)}" if output_params else "",
            )
        _timed(
            "3f_run_invocation",
            lambda: duck.bulk_insert(
                "_run_invocation",
                ("run_id", "invocation_id"),
                [(run_id, inv) for inv in run_inv_ids],
                conflict_cols=["run_id", "invocation_id"],
            ),
        )
        _t_commit = _time.perf_counter()
    timings["3g_commit"] = _time.perf_counter() - _t_commit
    _timed("4_replaced", lambda: _log_replaced(duck, run_id))
