"""Bipartite provenance model — identity helpers and writes.

The tables are declared in ``scidb.store.tables`` (the one owner of the project
database's DDL); this module computes ids and writes rows.

This module implements the storage-side primitives for the simplified
provenance system described in ``docs/claude/lineage-simplification.md``.

The graph is **bipartite**: *records* (entities — variables and constants)
and *invocations* (activities — unique function calls). Data flow is captured
entirely by edges in ``_invocation_input`` / ``_invocation_output``, so
traversal is a plain recursive SQL join rather than Python-side JSON parsing.

Everything here is **content-addressed and idempotent**: re-running an
identical pipeline reproduces every id, so all inserts are
``ON CONFLICT DO NOTHING`` and no duplicate provenance is written. The one
exception is ``_run`` (the audit log), which gets a fresh row per execution.

Identity (see §5 of the design doc)::

    constant record_id = hash("__constant__" | content_hash(value))
    invocation_id      = hash(function_hash | as_table | distribute
                              | sorted(input bindings) | function name)
    output record_id   = hash(type | schema_version | content_hash(data)
                              | invocation_id | output_num)
    run_id             = fresh unique id per for_each execution (NOT addressed)
"""

from __future__ import annotations

import hashlib
import re
import logging
import uuid
from collections.abc import Iterable
from typing import Any

from scicanonicalhash import canonical_hash

logger = logging.getLogger(__name__)

__all__ = [
    "CONSTANT_TYPE",
    "compute_wiring_id",
    "split_call_site_outputs",
    "parse_path_input_spec",
    "path_input_key_of",
    "strip_path_input_specs",
    "GLUE_INPUT_PARAM",
    "GLUE_EXTRA_PARAM_PREFIX",
    "glue_extra_param",
    "parse_glue_extra_param",
    "GLUE_TYPE",
    "CONSTANT_GLUE_TYPE",
    "PATHINPUT_GLUE_TYPE",
    "GLUE_RECORD_TYPES",
    "NON_VARIABLE_INPUT_TYPES",
    "INTERNAL_RECORD_TYPES",
    "PATHINPUT_TYPE",
    "SELECTION_TYPE",
    "SELECTION_VALUE_TYPE",
    "MERGE_TYPE",
    "MERGE_VALUE_TYPE",
    "compute_merge_record_id",
    "compute_selection_record_id",
    "PATHINPUT_VALUE_TYPE",
    "SAVE_FUNCTION_NAME",
    "compute_constant_record_id",
    "constant_record_id_from_hash",
    "compute_glue_invocation_id",
    "compute_glue_record_id",
    "compute_invocation_id",
    "compute_pathinput_record_id",
    "compute_save_invocation_id",
    "generate_run_id",
    "normalize_as_table",
    "constant_value_repr",
    "constant_value_type",
    "insert_record_entity",
    "insert_function_sources",
    "insert_record_entities",
]

# Sentinel ``type`` value for constant records in ``_record``. Constants have
# no schema_id (schema-global) and no producing invocation.
CONSTANT_TYPE = "__constant__"

# Sentinel ``type`` for a *PathInput spec* input record. A PathInput resolves to a
# per-combo filepath (deliberately NOT in the graph), but its SPEC (template +
# root_folder) is config-level and recorded as a distinctly-typed input edge so
# the GUI/variant queries can surface it. Treated like a constant everywhere edges
# are bucketed into variables/constants, and — like a constant — PART of
# ``invocation_id`` since 2026-09-25 (``provenance_save._pathinput_bindings``):
# one function reading two files is two invocations.
PATHINPUT_TYPE = "__pathinput__"

# The ``value_type`` a PathInput spec row carries in ``_constant`` — the
# constant *value* type column, NOT the ``_record.type`` sentinel above (the
# two live in different tables and must not be swapped). Defined once so the
# writer and anything that counts/filters those rows can't drift apart.
PATHINPUT_VALUE_TYPE = "PathInput"

# Sentinel ``function_name`` for a *synthetic save invocation* — the activity row
# that anchors a direct ``.save(..., kw=v)`` call's non-schema kwargs as constant
# inputs (so they become graph-derivable branch params instead of living in
# ``version_keys``). Not a real pipeline function: queries that enumerate pipeline
# nodes / function variants must exclude ``function_name = SAVE_FUNCTION_NAME``.
# (``_invocation.function_name``/``function_hash`` are NOT NULL, so we use a
# sentinel string rather than NULL.)
SAVE_FUNCTION_NAME = "__save__"

# Sentinel ``type`` for a *virtual glue record* — the provenance node standing
# in for a glue chain's in-memory, never-saved output (see
# ``docs/claude/free-code-glue-nodes.md`` §2). It has the same ``schema_id`` as
# the record it reshapes, but **no** ``_record_save`` row, no data-table row
# and nothing loadable: the data is not saved, only the node is. That is what
# lets an edited glue change the consumer's ``invocation_id`` — ``skip_computed``
# compares bindings, and this is the binding that moves.
#
# Anything that enumerates real records must skip it. Most paths already do,
# because they either filter on a concrete variable type or join ``_record_save``
# (which a virtual record never has).
GLUE_TYPE = "__glue__"

# Sentinel ``type`` for the virtual record of a **Parameter-fed** glue chain —
# the constant-head twin of :data:`GLUE_TYPE` (docs/claude/free-code-glue-nodes.md
# §1): ``constant(raw) -> glue -> __constant_glue__ -> consumer``. Its own type,
# so "is this input a variable?" is decided ONCE, when the record is written,
# instead of by a source lookup in every reader. No schema location (a constant
# has none), no save event, no data.
CONSTANT_GLUE_TYPE = "__constant_glue__"

# Sentinel ``type`` for the virtual record of a **PathInput-fed** glue chain —
# the PathInput-head twin of :data:`CONSTANT_GLUE_TYPE`
# (docs/claude/free-code-glue-nodes.md §1, "A PathInput-fed parameter"):
# ``__pathinput__ -> glue -> __pathinput_glue__ -> consumer``. Readers put the
# param back among the call's PathInputs. No schema location, no save event,
# no data.
PATHINPUT_GLUE_TYPE = "__pathinput_glue__"

# Sentinel ``type`` for what a schema selection narrowed below the iterated level
# (``scidb.run.selection_axis``). Like a PathInput spec it is an input edge with
# its value in ``_constant``: part of ``invocation_id`` through the edges, never a
# variable and never one of the function's constants. A call that narrowed
# nothing has no such edge, so its id is unchanged.
SELECTION_TYPE = "__selection__"
SELECTION_VALUE_TYPE = "Selection"

# Sentinel ``type`` for a *Merge* input record (docs/claude/merge-node.md). A
# Merge-fed argument has one edge per constituent record it read (lineage,
# ``scidb.run.merge_lineage``) PLUS one edge to this record, whose value in
# ``_constant`` is the Merge's ``to_key()`` (name, how, constituents). It is what
# lets the recorded call site name the Merge exactly as the forward
# ``call_site_inputs`` does, makes ``how`` part of ``invocation_id``, and lets
# history draw the Merge node. No schema location, no save event, no data.
MERGE_TYPE = "__merge__"
MERGE_VALUE_TYPE = "Merge"

# The type sets readers test against — THE owners; never spell the members
# inline (in SQL or Python), or one reader drifts when a type is added.
#: Every virtual glue record, any head.
GLUE_RECORD_TYPES = (GLUE_TYPE, CONSTANT_GLUE_TYPE, PATHINPUT_GLUE_TYPE)
#: Input records that are NOT a variable input: a constant, a PathInput spec,
#: a Parameter-fed or PathInput-fed glue record (a constant / a file,
#: reshaped), or a selection's axis. A variable-head glue record IS a variable
#: input (it stands in for the reshaped variable).
NON_VARIABLE_INPUT_TYPES = (
    CONSTANT_TYPE,
    PATHINPUT_TYPE,
    CONSTANT_GLUE_TYPE,
    PATHINPUT_GLUE_TYPE,
    SELECTION_TYPE,
    MERGE_TYPE,
)
#: Record types that are provenance plumbing, never user data.
INTERNAL_RECORD_TYPES = (
    CONSTANT_TYPE,
    PATHINPUT_TYPE,
    GLUE_TYPE,
    CONSTANT_GLUE_TYPE,
    PATHINPUT_GLUE_TYPE,
    SELECTION_TYPE,
    MERGE_TYPE,
)

# ``param_name`` on a glue invocation's single input edge. Fixed rather than
# taken from the glue's own signature: parameter names never bind anything
# (edges do), and a stable name keeps the id reproducible when the glue body is
# reformatted.
GLUE_INPUT_PARAM = "input"

# ``param_name`` prefix of a glue invocation's EXTRA-input edges: one per
# constant extra input (``GlueSpec.extra_inputs``), ``extra:<glue>:<arg>``,
# pointing at an ordinary ``__constant__`` record. The glue name is part of it
# because one hop applies a whole chain, and two glue nodes in it may both take
# an argument of the same name. Readers take the hop's SOURCE from the
# ``GLUE_INPUT_PARAM`` edge only, never from these.
GLUE_EXTRA_PARAM_PREFIX = "extra:"


def glue_extra_param(glue_name: str, arg: str) -> str:
    """The ``param_name`` of one glue extra-input edge."""
    return f"{GLUE_EXTRA_PARAM_PREFIX}{glue_name}:{arg}"


def parse_glue_extra_param(param_name: str) -> "tuple[str, str] | None":
    """``(glue name, argument)`` for a glue extra-input edge, else None."""
    if not param_name or not param_name.startswith(GLUE_EXTRA_PARAM_PREFIX):
        return None
    glue_name, sep, arg = param_name[len(GLUE_EXTRA_PARAM_PREFIX):].rpartition(":")
    if not sep or not glue_name or not arg:
        return None
    return glue_name, arg

# All record_ids (variables, constants, outputs) are 16 hex chars so they join
# uniformly across the bipartite graph. Matches scicanonicalhash.generate_record_id.
_ID_LEN = 16


def _sha16(*parts: str) -> str:
    """SHA-256 of ``parts`` joined by ``|``, truncated to 16 hex chars."""
    combined = "|".join(parts).encode("utf-8")
    return hashlib.sha256(combined).hexdigest()[:_ID_LEN]


# ---------------------------------------------------------------------------
# Identity helpers
# ---------------------------------------------------------------------------
def constant_record_id_from_hash(content_hash: str) -> str:
    """Content-addressed constant id from a precomputed content hash.

    The hash must be ``canonical_hash(value)`` so this agrees with
    :func:`compute_constant_record_id`. Used by the lineage save path, which has
    the constant's hash (``canonical_hash``) but
    not always the raw value.
    """
    return _sha16(CONSTANT_TYPE, f"content:{content_hash}")


def compute_selection_record_id(axis_json: str) -> str:
    """Id of a selection's axis record, from ``SelectionAxis.to_json``."""
    return _sha16(SELECTION_TYPE, f"content:{axis_json}")


def compute_constant_record_id(value: Any) -> str:
    """Content-addressed id for a constant value.

    Constants are schema-global: the same value reused anywhere in any pipeline
    maps to one ``_record`` / ``_constant`` row. The id depends only on the
    value's canonical content hash, not on where or how it is consumed.
    """
    rid = constant_record_id_from_hash(canonical_hash(value))
    logger.debug("compute_constant_record_id(%r) = %s", value, rid)
    return rid


def level_term(level) -> "list[str] | None":
    """THE identity spelling of an iteration level: its keys SORTED, or None
    when the activity has no level. A level is a set of keys, so the order the
    schema keys are declared in must not change a step's identity
    (2026-12-06, plan-order-free-keys.md stage A). Every identity use calls
    this: the ``level:`` term here, the ``__level`` version key (record ids)
    and ``run_options_label`` (pins, currency)."""
    return None if level is None else sorted(str(k) for k in level)


def distribute_sql(alias: str = "") -> str:
    """SQL for one ``distribute`` value from an ``_invocation`` row's two
    columns (``distribute`` BOOLEAN, ``distribute_to`` VARCHAR): the stated
    target, else ``'true'`` / ``'false'``. THE reader of the pair; a
    reader passes the value through ``scifor.distribute.distribute_option``
    (or straight to ``compute_invocation_id`` / ``run_options_label``, which
    do), so every id, label and config rebuilt from a row agrees."""
    p = f"{alias}." if alias else ""
    return f"COALESCE({p}distribute_to, CAST({p}distribute AS VARCHAR))"


# ---------------------------------------------------------------------------
# Table macros: the shared SQL fragments every provenance reader joins through.
# Their bodies are defined HERE, from this module's constants, so SQL and Python
# name the same types and kinds; ``scidb.store.tables.ensure_macros`` creates
# them in the database (``CREATE OR REPLACE``, on every open, so the body in
# the file always matches this code).
# ---------------------------------------------------------------------------
#: ``FROM scidb_invocation() inv``: ``_invocation`` with ``distribute`` read
#: through :func:`distribute_sql` (VARCHAR: the stated target, else
#: ``'true'``/``'false'``). Every reader of the column pair goes through it.
INVOCATION_MACRO = "scidb_invocation"
#: ``FROM scidb_lineage_edge() e``: every ``_invocation_input`` edge with its
#: input's type, constant value and its lineage ``kind`` (``EDGE_*`` below).
LINEAGE_EDGE_MACRO = "scidb_lineage_edge"

# What an input edge means to an upstream lineage walk (the ``kind`` column of
# ``scidb_lineage_edge()``). Only ``variable`` edges are walked into.
#: Display-only constant text (``scidb.model.display``): never a branch param.
EDGE_DISPLAY = "display"
#: A PathInput spec, glued or not: no variable, no sweep constant, no parent.
EDGE_PATH_INPUT = "path_input"
#: A Merge's own record; its constituents are separate edges.
EDGE_MERGE = "merge"
#: A selection's axis: a coordinate, accumulated like a constant.
EDGE_SELECTION = "selection"
#: A constant: a branch param, namespaced by the consuming function.
EDGE_CONSTANT = "constant"
#: A Parameter-fed glue record: a constant of the consumer (its RAW value).
EDGE_CONSTANT_GLUE = "constant_glue"
#: Everything else, an unknown record included: a parent to walk into.
EDGE_VARIABLE = "variable"


def _sql_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_in(values) -> str:
    return "(" + ", ".join(_sql_literal(v) for v in values) + ")"


def provenance_macros() -> tuple[tuple[str, str], ...]:
    """``((name, body), ...)`` for every provenance table macro; the body is
    what follows ``CREATE MACRO name() AS TABLE``."""
    from scidb.model.display import DISPLAY_SELECTOR

    invocation = (
        "SELECT invocation_id, function_name, function_hash, "
        f"{distribute_sql()} AS distribute, as_table, for_columns, "
        "across_variants, iteration_level FROM _invocation"
    )
    edge = (
        "SELECT ii.invocation_id, ii.param_name, ii.input_record_id, ii.selector, "
        "ii.declared_name, r.type AS input_type, c.value_repr, "
        "CASE "
        f"WHEN r.type = {_sql_literal(CONSTANT_TYPE)} "
        f"AND ii.selector = {_sql_literal(DISPLAY_SELECTOR)} "
        f"THEN {_sql_literal(EDGE_DISPLAY)} "
        f"WHEN r.type IN {_sql_in((PATHINPUT_TYPE, PATHINPUT_GLUE_TYPE))} "
        f"THEN {_sql_literal(EDGE_PATH_INPUT)} "
        f"WHEN r.type = {_sql_literal(MERGE_TYPE)} THEN {_sql_literal(EDGE_MERGE)} "
        f"WHEN r.type = {_sql_literal(SELECTION_TYPE)} THEN {_sql_literal(EDGE_SELECTION)} "
        f"WHEN r.type = {_sql_literal(CONSTANT_TYPE)} THEN {_sql_literal(EDGE_CONSTANT)} "
        f"WHEN r.type = {_sql_literal(CONSTANT_GLUE_TYPE)} "
        f"THEN {_sql_literal(EDGE_CONSTANT_GLUE)} "
        f"ELSE {_sql_literal(EDGE_VARIABLE)} END AS kind "
        "FROM _invocation_input ii "
        "LEFT JOIN _record r ON r.record_id = ii.input_record_id "
        "LEFT JOIN _constant c ON c.record_id = ii.input_record_id"
    )
    return ((INVOCATION_MACRO, invocation), (LINEAGE_EDGE_MACRO, edge))


def compute_invocation_id(
    function_hash: str,
    as_table: Iterable[str] | None,
    distribute: "bool | str",
    input_bindings: Iterable[tuple],
    across_variants: Iterable[str] | None = None,
    iteration_level: Iterable[str] | None = None,
    function_name: str | None = None,
    path_outputs: "dict | None" = None,
) -> str:
    """Content-addressed id for a unique function call (an *activity*).

    Args:
        function_hash: AST hash of the function source (``compute_function_hash``).
        as_table: Resolved aggregated param names. Order-insensitive (sorted in).
        distribute: Post-call fan-out: False, True (the tree's target) or a
            schema key name (the stated target, 2026-12-06). A name adds a
            ``distribute_to`` term: the same call distributed to ``speed`` by
            the tree and to ``trial`` by name writes different records. Ids
            for ``True`` and off are unchanged. Readers of a stored row pass
            :func:`distribute_sql` of its two columns.
        across_variants: Params whose records were pooled across every variant
            group into the one call (``AcrossVariants``) instead of the
            default split. Identity-bearing like ``as_table``: the same edge
            set called pooled and called split are different computations
            (the pooled frame carries the branch params as columns). Folded in
            ONLY when non-empty, so every id computed before 2026-09-20 is
            unchanged.
        iteration_level: The schema keys the call ITERATED, in dataset order
            (``[]`` = one call over the whole dataset). Identity-bearing
            (2026-10-01): a PathInput-only loader run per subject and the same
            loader run once write the same edges, so nothing else tells them
            apart (docs/claude/iteration-level-identity.md). Folded in whenever
            it is not None. ``None`` is only for activities that have no level
            (glue hops, the synthetic ``__save__``).
        function_name: The RECORDED name (``scifor.project.names.function_name``, the
            ``__fn`` version key). Identity-bearing (2026-10-23,
            plan-library-fork-chain R2): the same code recorded under two
            names -- ``filter_emg`` and, after Share as library,
            ``emg_alice.filter_emg`` -- is two activities, as its records
            already were (``__fn`` is in every record id). Without it a
            renamed function's runs landed on the OLD name's ``_invocation``
            row (``ON CONFLICT DO NOTHING``), so the new name never had
            history and its node could never go green. Folded in whenever it
            is not None; ``None`` only for activities with no function of their
            own (glue hops, the synthetic ``__save__``).
        path_outputs: ``{param: PathOutput name}`` (scidb.model.figure_identity):
            which named figure or report the call writes. Identity-bearing
            (2026-12-03): two named instances of one function on the same
            inputs are two activities. Folded in ONLY when non-empty, so every
            id computed for a call without a PathOutput is unchanged. Stored in
            ``_invocation_path_output`` for the backward readers.
        input_bindings: Iterable of input edges, one per realized input (variable
            *and* constant): ``bindings.Binding`` objects, or the legacy
            ``(param_name, input_record_id)`` / ``(param_name, input_record_id,
            selector)`` tuples they replace. ``selector`` qualifies
            wrappers that change *which* data is consumed without changing the
            record — notably ``ColumnSelection`` (e.g. ``{"columns": [...]}``) —
            so two calls selecting different columns of the same record get
            distinct ids. Order-insensitive.

    ``where`` is deliberately excluded — it only filters which records load, and
    its whole effect on the computation is the surviving input set = these very
    bindings (see §10.1). Re-running the same call reproduces this id exactly.
    """
    # Every edge is a ``bindings.Binding``; the two tuple arities the caller
    # may still hand in are coerced (same bytes — the parity suite pins it).
    from scifor.distribute import distribute_option

    from scidb.run.bindings import Binding

    distribute = distribute_option(distribute)
    norm: list[tuple[str, str, str]] = []
    for b in input_bindings:
        edge = Binding.coerce(b)
        norm.append((edge.param, edge.rid, "" if edge.selector is None else edge.selector))
    bindings = sorted(norm)
    parts = [
        f"fn_hash:{function_hash}",
        f"as_table:{canonical_hash(sorted(as_table or []))}",
        f"distribute:{bool(distribute)}",
        f"inputs:{canonical_hash(bindings)}",
    ]
    pooled = sorted(str(p) for p in (across_variants or []))
    if pooled:
        parts.append(f"across_variants:{canonical_hash(pooled)}")
    level = level_term(iteration_level)
    if level is not None:
        parts.append(f"level:{canonical_hash(level)}")
    if isinstance(distribute, str) and distribute:
        parts.append(f"distribute_to:{distribute}")
    if function_name is not None:
        parts.append(f"fn:{function_name}")
    from scidb.model.figure_identity import path_outputs_term

    named = path_outputs_term(path_outputs)
    if named:
        parts.append(f"path_outputs:{canonical_hash(named)}")
    inv_id = _sha16(*parts)
    logger.debug(
        "compute_invocation_id(fn=%s, fn_hash=%s, as_table=%s, distribute=%s, level=%s, "
        "%d bindings) = %s",
        function_name,
        function_hash,
        sorted(as_table or []),
        distribute,
        level,
        len(bindings),
        inv_id,
    )
    return inv_id


def compute_pathinput_record_id(value: str) -> str:
    """Id of the PathInput input record (see :data:`PATHINPUT_TYPE`) — ONE per
    PathInput NAME.

    *value* may be the identity key (``PathInput.to_key()``) or a full stored
    spec (``PathInput.to_spec()``): both reduce to the name's key
    (:func:`path_input_key_of`), so the save side (which holds keys), the
    predict side (which reads stored specs) and the skip side agree by
    construction, and a PathInput whose files moved keeps its id.
    """
    key = path_input_key_of(value)
    if key is None:
        raise ValueError(f"not a named PathInput key or spec: {value!r}")
    return _sha16(PATHINPUT_TYPE, f"spec:{key}")


def compute_merge_record_id(key: str) -> str:
    """Id of the Merge input record (see :data:`MERGE_TYPE`): one per Merge
    identity key (``Merge.to_key()`` / ``scifor.merge.merge_key``)."""
    return _sha16(MERGE_TYPE, f"key:{key}")


def compute_glue_record_id(
    chain_hash: str, input_record_id: str, input_set_signature: str
) -> str:
    """Content-addressed id for a *virtual glue record* (see :data:`GLUE_TYPE`).

    A glue node's output is never saved, but its provenance node is: this id
    stands in for the reshaped table so the consuming function's
    ``invocation_id`` changes when the glue body changes. That is the whole
    point — ``skip_computed`` compares *bindings*, never version_keys, so glue
    that only entered version_keys would leave every downstream record green
    and stale.

    Three components, each load-bearing:

    * ``chain_hash`` — the glue bodies, in order. An edit is a new record.
    * ``input_record_id`` — the record being reshaped. One virtual record per
      input record, so per-row provenance survives the hop.
    * ``input_set_signature`` — for a variable head,
      :func:`scidb.run.glue.glue_set_signature`. A whole-table chain signs the
      whole input rid set: it may legitimately read across rows, so its result
      depends on the entire set, and without this a *growing* input set would
      not force a recompute (the same hole that was already closed for
      aggregation ``skip_computed``). A per-iteration chain (the default since
      2026-12-10) reads only its own slice, which the consumer's bindings
      already cover, so it signs with a constant and adding a record leaves
      every other record's id alone. Parameter- and PathInput-headed hops put
      the glued value's hash here instead (``glue.constant_glue_rid``).
    """
    return _sha16(
        GLUE_TYPE,
        f"chain:{chain_hash}",
        f"input:{input_record_id}",
        f"set:{input_set_signature}",
    )


def compute_glue_invocation_id(
    chain_hash: str, input_record_id: str, input_set_signature: str
) -> str:
    """Activity id for the glue application that produced a virtual record.

    Keyed on the same three components as :func:`compute_glue_record_id`, via
    the ordinary :func:`compute_invocation_id` recipe so the glue hop is a
    normal activity to every traversal that walks the graph.
    """
    return compute_invocation_id(
        f"{chain_hash}:{input_set_signature}",
        None,
        False,
        [(GLUE_INPUT_PARAM, input_record_id, None)],
    )


def compute_save_invocation_id(output_record_id: str) -> str:
    """Content-addressed id for a *synthetic save invocation* (see
    :data:`SAVE_FUNCTION_NAME`).

    Keyed 1:1 by the saved record's id (not by the kwargs) so that two different
    variables saved at the same schema with the same kwarg, and re-saves of the
    same record, never collide on ``invocation_id`` / ``_invocation_output`` PK.
    Idempotent: identical content → same ``output_record_id`` → same id → ON
    CONFLICT DO NOTHING. The kwargs still ride on the constant input edges, so
    ``derived_branch_params`` recovers them.
    """
    return _sha16(SAVE_FUNCTION_NAME, output_record_id)


def normalize_as_table(as_table_value, loadable_params) -> list[str]:
    """Resolve an ``as_table`` flag to a sorted list of aggregated param names.

    Shared by the save path and the skip/predict path so both compute the same
    ``invocation_id``. ``True`` means "aggregate every loadable input"; a list is
    used as-is. Order-insensitive (sorted).
    """
    if as_table_value is True:
        return sorted(str(p) for p in loadable_params)
    if isinstance(as_table_value, (list, tuple)):
        return sorted(str(x) for x in as_table_value)
    return []


def generate_run_id() -> str:
    """Fresh, non-content-addressed id for one ``for_each`` execution.

    Unlike everything else here this is intentionally unique per call so the
    ``_run`` audit log captures *every* execution event — even a re-run that
    reproduces existing (deduped) invocations.
    """
    return uuid.uuid4().hex[:_ID_LEN]


# ---------------------------------------------------------------------------
# Constant value rendering
# ---------------------------------------------------------------------------
def constant_value_repr(value: Any) -> str:
    """Human-readable rendering of a constant value for ``_constant.value_repr``."""
    return repr(value)


def constant_value_type(value: Any) -> str:
    """Type label for ``_constant.value_type`` (e.g. ``"int"``, ``"str"``)."""
    return type(value).__name__


def constants_identity_key(constants: Any) -> tuple:
    """A hashable, order-independent key for a ``{param: value}`` constants map.

    Every consumer that groups or de-duplicates variants needs the *same*
    notion of "these two calls used the same constants", and the value side of
    that map is **not** restricted to scalars: an inline table under
    ``[parameters]`` in ``scistack_entities.toml`` *is* the value, so a
    constant can legitimately be a ``dict`` (or a ``list``) — see
    docs/claude/entities-toml-format.md rule 2 and ``_format_matlab_value``,
    which renders exactly those into MATLAB structs/arrays.

    A plain ``tuple(sorted(constants.items()))`` is therefore a trap: it is
    hashable only while every value happens to be a scalar, and raises
    ``TypeError: unhashable type: 'dict'`` the first time a real project
    declares a config-table parameter. ``repr`` is deterministic for a given
    content and order, so identical maps collapse and different ones don't —
    the same recipe ``provenance_save.record_run`` already uses for its
    invocation cache key.

    Returns ``()`` for anything that is not a dict, so callers can pass a
    possibly-missing field straight through.
    """
    if not isinstance(constants, dict):
        return ()
    return tuple(sorted((str(k), constant_value_repr(v)) for k, v in constants.items()))


# ---------------------------------------------------------------------------
# Record entity writes
# ---------------------------------------------------------------------------
# Every saved record — raw/manual AND computed — gets one ``_record`` row so the
# entities table is the complete node set for graph traversal. Computed records
# additionally get invocation/edge rows (see provenance_save.record_run); raw
# records have no producing invocation and terminate the upward walk.
_RECORD_INSERT = (
    "INSERT INTO _record "
    "(record_id, created_at, type, schema_id, content_hash, schema_version) "
    "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (record_id) DO NOTHING"
)


def insert_record_entity(
    duck,
    record_id: str,
    created_at: str,
    type_name: str,
    schema_id: int | None,
    content_hash: str | None,
    schema_version: int | None,
) -> None:
    """Insert one ``_record`` entity row (idempotent). ``_record`` is
    write-once: whether a record is excluded is ``scidb.store.record_exclusion``."""
    duck.execute(
        _RECORD_INSERT,
        [
            record_id,
            created_at,
            type_name,
            schema_id,
            content_hash,
            schema_version,
        ],
    )


_RECORD_COLUMNS = (
    "record_id",
    "created_at",
    "type",
    "schema_id",
    "content_hash",
    "schema_version",
)


def insert_record_entities(duck, rows: list[tuple]) -> None:
    """Bulk-insert ``_record`` rows. Each row is
    ``(record_id, created_at, type, schema_id, content_hash, schema_version)``.

    Uses a single vectorized ``INSERT ... SELECT`` (see ``SciDuck.bulk_insert``);
    the previous per-row ``executemany`` cost ~497s for 8k rows into this
    PK-indexed table."""
    duck.bulk_insert("_record", _RECORD_COLUMNS, rows, conflict_cols=["record_id"])


# ---------------------------------------------------------------------------
# Function source (the tables themselves are declared in scidb.store.tables)
# ---------------------------------------------------------------------------


def insert_function_sources(
    duck, function_hash: str, units: dict, entry_name: str | None = None
) -> int:
    """Store the source behind ``function_hash``. Returns the row count written.

    Idempotent (``ON CONFLICT DO NOTHING``) and content-keyed, so re-running an
    unchanged function rewrites nothing and re-running an edited one files its
    source under the new hash beside the old. Never overwrites: a captured
    version stays captured, which is the point — the old body is otherwise
    unrecoverable the moment the file is saved.

    Failure here must never fail a save. The caller treats it as best-effort:
    losing source costs traceability, losing the run costs the user's work.
    """
    if not function_hash or not units:
        return 0
    rows = [
        (function_hash, name, source, name == entry_name)
        for name, source in units.items()
    ]
    duck.bulk_insert(
        "_function_source",
        ("function_hash", "unit_name", "unit_source", "is_entry"),
        rows,
        conflict_cols=["function_hash", "unit_name"],
    )
    logger.debug(
        "insert_function_sources: %s -> %d unit(s) (entry=%s)",
        function_hash[:12],
        len(rows),
        entry_name,
    )
    return len(rows)


# ---------------------------------------------------------------------------
# Call-site identity: the WIRING (Stage 1 of plan-architecture-2026-09-20)
# ---------------------------------------------------------------------------
# A call site is a function plus the SHAPE of what feeds it — which variable
# types, which PathInputs, which outputs — and nothing about the values: the
# constants vary per variant, the data per record. It is the identity the
# canvas keys a node by, and the subject every `_intent` statement is about.
#
# This recipe used to live only in scistack_gui.domain.graph_builder, the GUI
# predicting an id nothing in scidb computed; each disagreement between the
# canvas and the run path grew a normalisation patch on the GUI side
# (`strip_path_input_params`). One owner now, below every caller, with the
# normalisation INSIDE the recipe so there is exactly one view to hash. The
# bytes are unchanged: node ids key saved layout positions and scope
# membership, so the payload here is the GUI's, verbatim.


def parse_path_input_spec(value) -> "dict | None":
    """``{"name", "template", "root_folder"}`` when *value* (an ``__inputs`` /
    ``input_types`` entry, or a stored ``__pathinput__`` value) is a PathInput,
    else ``None``.

    The JSON of ``PathInput.to_spec()`` (everything) or ``PathInput.to_key()``
    (the name alone — ``template`` and ``root_folder`` come back ``None``).
    The ONE parser — `scidb.inspect.graph`, `scidb.store.database` and the GUI's
    `graph_builder` each carried a copy before 2026-09-20.
    """
    import json as _json

    if not isinstance(value, str) or not value.startswith("{"):
        return None
    try:
        parsed = _json.loads(value)
    except (_json.JSONDecodeError, TypeError):
        return None
    if not isinstance(parsed, dict) or parsed.get("__type") != "PathInput":
        return None
    return {
        "name": parsed.get("name"),
        "template": parsed.get("template"),
        "root_folder": parsed.get("root_folder"),
    }


_MERGE_WRAPPER_RE = re.compile(
    r"^(?:(?:Fixed|Variant|AcrossVariants)\()*([A-Za-z_][A-Za-z0-9_]*)"
)


def parse_merge_spec(value) -> "dict | None":
    """``{"name", "how", "tables", "types", "constituents"}`` when *value* (an ``__inputs`` /
    ``input_types`` entry) is a ``Merge.to_key()``, else ``None``.

    ``tables`` are the constituents' identity spellings in join order;
    ``types`` the variable type each one reads (``Fixed(X, ...)``,
    ``Variant(X, ...)``, ``X[...]`` all read ``X``), ``None`` when it is not a
    variable; ``constituents`` each one as a spec
    (``scidb.model.merge.constituent_spec_from_key``: type, columns, excl,
    wrappers), ``None`` for a shape a spec cannot describe.
    THE parser (docs/claude/merge-node.md): the GUI's history
    reconstruction and anything else reading a recorded Merge use this.
    """
    import json as _json

    if not isinstance(value, str) or not value.startswith("{"):
        return None
    try:
        parsed = _json.loads(value)
    except (_json.JSONDecodeError, TypeError):
        return None
    if not isinstance(parsed, dict) or parsed.get("__type") != "Merge":
        return None
    from scidb.model.merge import constituent_spec_from_key

    tables = [str(t) for t in parsed.get("tables") or []]
    types = []
    constituents = []
    for t in tables:
        m = _MERGE_WRAPPER_RE.match(t)
        types.append(m.group(1) if m and not t.startswith("<") else None)
        constituents.append(constituent_spec_from_key(t))
    return {
        "name": parsed.get("name"),
        "how": parsed.get("how") or "exact",
        "tables": tables,
        "types": types,
        "constituents": constituents,
    }


def path_input_key_of(value) -> "str | None":
    """The identity key (``PathInput.to_key()``) of a stored PathInput spec or
    key, or ``None`` when *value* is not a NAMED PathInput.

    Every reader that turns a recorded PathInput back into identity — a call
    id, a predicted invocation, a skip comparison — goes through this, so the
    name is the only thing any of them can see.
    """
    from scifor.pathinput import path_input_key

    parsed = parse_path_input_spec(value)
    if parsed is None or not parsed.get("name"):
        return None
    return path_input_key(parsed["name"])


def strip_path_input_specs(input_types: dict) -> dict:
    """*input_types* without the entries that are really PathInput specs.

    A raw variant row records a PathInput-fed parameter inside
    ``input_types`` beside the genuine variable inputs; the canvas view
    partitions it out. Anything that hashes an input shape has to agree on
    which view it is using — so the hash strips it itself (see
    :func:`compute_wiring_id`) and callers may pass either view.
    """
    return {
        k: v
        for k, v in (input_types or {}).items()
        if parse_path_input_spec(v) is None
    }


def _wiring_input_term(value):
    """One input's term in the wiring payload: a one-item collection
    collapses to its item (so ``["X"]`` hashes as ``"X"``), a multi-type
    (EachOf) input is sorted (so edge order doesn't matter), anything else is
    used as-is. The bare form is the one every recorded id was computed from,
    so collapsing toward it changes no existing id."""
    if isinstance(value, (list, set, tuple)):
        items = sorted(value)
        return items[0] if len(items) == 1 else items
    return value


def compute_wiring_id(
    fn_name: str, input_types: dict, out_types, path_inputs: "dict | None"
) -> str:
    """16-hex id for a function's WIRING: name + loadable-input shape +
    output types — the call_id recipe minus constants, so constant-value
    variants of one call share one canvas node. Deterministic across graph
    builds.

    ``path_inputs`` is ``{param_name: declared PathInput name}`` and is part
    of the shape: two call sites of one function fed by DIFFERENT PathInputs
    into the same output hashed identically without it. Omitted from the
    payload when empty — mirroring ``to_config_keys``, which drops
    ``__inputs`` rather than emitting ``{}`` — so only PathInput-fed call
    sites have their ids affected by the term.

    A PathInput is represented by that term and ONLY that term: any spec
    left in ``input_types`` is stripped here rather than counted twice, so
    the canvas's partitioned view and a raw variant's ``input_types`` hash
    alike. That disagreement is what once made a graduated PathInput-fed
    node unrunnable ("No pipeline history or output connections found" for
    a green, fully wired node).

    A single-type input hashes the same whether it is spelled ``"X"`` or
    ``["X"]`` (:func:`_wiring_input_term`). History always spells it bare,
    while an edge-derived candidate list spells it as a one-item list; the
    A named ``plot_`` figure needs no term here: each name records into its own
    implicit type (``scidb.model.figure_identity.figure_type``), so two named
    instances already differ by their OUTPUT type (2026-12-03).
    equivalence lives here so no caller has to remember to flatten first.
    """
    import json as _json

    input_types = strip_path_input_specs(input_types)
    payload_obj: dict = {
        "fn": fn_name,
        "inputs": {k: _wiring_input_term(v) for k, v in sorted(input_types.items())},
        "outputs": sorted(out_types),
    }
    if path_inputs:
        payload_obj["path_inputs"] = dict(sorted(path_inputs.items()))
    payload = _json.dumps(payload_obj, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


#: Above this many recorded output types a call site is not split: the subset
#: search is 2^n, and no real step writes this many variables from one call.
SPLIT_MAX_OUTPUTS = 6


def split_call_site_outputs(
    fn_name: str,
    input_types: dict,
    outputs,
    path_inputs: "dict | None",
    claimed_wirings=(),
) -> "list[tuple[str, frozenset]]":
    """``[(wiring_id, outputs), ...]`` — which of a call site's recorded output
    types form ONE wiring, sorted by wiring id. THE owner of "the outputs in a
    wiring": the canvas build and the run path both ask here.

    A call site (``call_id``) is the function, its inputs, constants and run
    options — NOT its outputs. So every run reading the same inputs is one call
    site however many variables it saved into, and there are two reasons it can
    hold several output types:

    * one call wrote them together — a multi-output function;
    * separate runs saved the same inputs into different variables — the node's
      output was REWIRED (pandas.read_csv: Demographics, then DemographicsTable;
      scistack.log 2026-09-29).

    Provenance cannot tell those apart. The GUI can: every Run records, at
    dispatch, the wiring of the outputs it writes together (``_node_wiring``,
    GUI-side, never in provenance — node-identity.md §7a). ``claimed_wirings``
    is that set, passed in. Every subset of the recorded outputs whose wiring
    was claimed is its own wiring; outputs no claim covers stay together as
    one remainder wiring — with no claims at all, that is the whole union, which
    is what a script-only history and the CLI (``call_site_wiring_ids``) get.

    Before this, the canvas hashed the union and the run path hashed one output
    per variant; the two agreed only for a single-output call site. After an
    output rewire the build minted a phantom node for the union wiring, whose
    Run matched no history ("matches none of the 2 candidate variant(s)").

    Overlapping claims are all kept: each is a real claim by some node, and
    which node each wiring lands on is identity resolution's decision.
    """
    outs = sorted({str(o) for o in (outputs or ()) if o})
    pis = dict(path_inputs or {})

    def _wid(subset) -> str:
        return compute_wiring_id(fn_name, input_types or {}, subset, pis)

    if len(outs) <= 1:
        return [(_wid(outs), frozenset(outs))]
    if len(outs) > SPLIT_MAX_OUTPUTS:
        logger.warning(
            "split_call_site_outputs: %s has %d output types %s — more than %d, "
            "not splitting (one wiring for all of them)",
            fn_name,
            len(outs),
            outs,
            SPLIT_MAX_OUTPUTS,
        )
        return [(_wid(outs), frozenset(outs))]

    from itertools import combinations

    claimed = set(claimed_wirings or ())
    found: dict[str, frozenset] = {}
    tried = 0
    for size in range(len(outs), 0, -1):
        for subset in combinations(outs, size):
            tried += 1
            wid = _wid(subset)
            if wid in claimed:
                found[wid] = frozenset(subset)
    covered = frozenset().union(*found.values()) if found else frozenset()
    remainder = [o for o in outs if o not in covered]
    result = dict(found)
    if remainder:
        result[_wid(remainder)] = frozenset(remainder)
    logger.debug(
        "split_call_site_outputs: %s outputs %s — %d subset(s) tried, claimed %s, "
        "remainder %s",
        fn_name,
        outs,
        tried,
        {w: sorted(s) for w, s in found.items()},
        remainder,
    )
    if len(result) > 1:
        overlapping = sum(len(s) for s in found.values()) > len(covered)
        logger.info(
            "split_call_site_outputs: %s splits into %d wirings %s (claimed by a "
            "Run: %s%s)%s",
            fn_name,
            len(result),
            {w: sorted(s) for w, s in sorted(result.items())},
            sorted(found),
            f"; unclaimed remainder {remainder}" if remainder else "",
            " — claims OVERLAP: two nodes claim a shared output" if overlapping else "",
        )
    return sorted(result.items())
