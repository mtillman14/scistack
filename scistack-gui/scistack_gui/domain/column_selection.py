"""
The GUI's view of a column selection.

A *column selection* is the GUI's way of saying ``MyVar["filename"]`` /
``MyVar[["a", "b"]]`` / ``MyVar.for_columns([...])`` for one function
parameter. It is stored per function node in ``_node_config`` (see
``docs/claude/gui-run-options-flow.md`` for that table's three id shapes) as::

    {"columnSelections": {"table_in": {"columns": ["filename"], "iterate": false}}}

A derived-key filter on the same input (``scidb.Keep``, "Keep only
joint_laterality = Ipsi" on the panel) is one more field of that entry,
``"keep": {"joint_laterality": "Ipsi"}``, so every route that carries a column
pick carries it (``docs/claude/derived-key-input-filters.md``).

It rides on the parameter's VARIABLE BINDING from there
(``edge_resolver.variable_binding``) down to ``build_run_inputs``, MATLAB
generation and code export.

**The shape is not defined here.** ``scidb.provenance.intent`` owns the ``columns``
aspect — its payload, its ``None``-means-whole-variable rule, its log
spelling and its stored serialisation — and this module is the GUI's
adapter onto it: binding-shaped helpers (:func:`from_binding`,
:func:`apply_to_bindings`) plus re-exports so existing GUI imports keep
working. Before 2026-09-19 this module and
``provenance_save.compute_input_selectors`` normalized the same thing
independently and agreed by convention; that is how a ``for_columns``
selection reached storage as "no selection". See
``docs/claude/intent-and-fact.md`` §5 and
``docs/claude/input-binding-round-trip.md``.

No I/O — everything here works on plain dicts, so the tolerated input shapes
can be pinned by unit tests without a database.

**Deliberately not part of the binding's identity.** ``variable_types_view``
still returns bare type names, so ``graph_builder.wiring_id`` and
``variant_resolver.compute_call_id`` are untouched by a column pick: which
columns a call reads is INVOCATION identity (the edge's selector), not
call-site identity — provenance stores an input edge as ``(param -> record
-> variable_type)``, ``pipeline_variants`` reconstructs ``__inputs =
{"table_in": "Trials"}``, the canvas node id is built from THAT, and since
2026-09-20 scidb's forward ``to_call_id`` hashes the same call-site view
(``ForEachConfig.call_site_inputs``). Forward, backward and the GUI's
prediction agree, and ``scidb/tests/test_identity_parity.py`` keeps it so.
See ``docs/claude/column-selection.md`` §From the GUI.
"""

from __future__ import annotations

import logging

from scidb.provenance.intent import describe_columns as describe
from scidb.provenance.intent import normalize_columns as normalize
from scidb.provenance.intent import (
    parse_selector,
    same_columns,
    selection_spec,
    selector_json,
    selects_columns,
)

logger = logging.getLogger(__name__)

__all__ = [
    "apply_to_bindings",
    "plan_groups",
    "describe",
    "from_binding",
    "normalize",
    "parse_selector",
    "same_columns",
    "selection_spec",
    "selector_json",
    "selects_columns",
]


def from_binding(binding: dict) -> "dict | None":
    """The selection carried by a variable binding, or ``None``.

    A binding without ``columns``/``iterate``/``keep`` is the ordinary whole-variable
    case, so this returns ``None`` for it.
    """
    if not binding:
        return None
    if not {"columns", "iterate", "keep"} & set(binding):
        return None
    return normalize(binding)


def apply_to_bindings(
    bindings: "dict[str, dict] | None",
    selections: "dict | None",
    context: str = "",
) -> "dict[str, dict]":
    """A COPY of *bindings* with each selection stamped onto its variable
    binding.

    Copies rather than mutates on purpose: ``_edge_targets`` builds every
    target from one shared ``base`` dict, so an in-place stamp would be
    applied through an alias and re-applied on the next derivation.

    A selection naming a parameter that is not variable-bound is dropped with
    a WARN, never raised on. That state is reachable without anything being
    broken — a parameter renamed in source, or rewired from a variable to a
    PathInput, leaves the old key behind in a config nobody rewrote — and a
    mid-run exception for a stale config entry would be a far worse failure
    than running with the whole variable.
    """
    from scistack_gui.domain.edge_resolver import BINDING_VARIABLE

    out = {p: dict(b) for p, b in (bindings or {}).items()}
    if not selections:
        return out

    prefix = f"[column_selection] {context}: " if context else "[column_selection] "
    for param, raw in selections.items():
        sel = normalize(raw)
        if sel is None:
            continue
        binding = out.get(param)
        if binding is None or binding.get("kind") != BINDING_VARIABLE:
            logger.warning(
                "%sselection %s names parameter %r, which is %s — the "
                "selection is ignored. Delete it on the node's Inputs "
                "section, or rewire that parameter to a variable.",
                prefix,
                describe(sel),
                param,
                "not bound at all"
                if binding is None
                else f"bound to a {binding.get('kind')}, not a variable",
            )
            continue
        for field in ("columns", "iterate"):
            binding.pop(field, None)
        if selects_columns(sel):
            binding["columns"] = list(sel["columns"])
            binding["iterate"] = sel["iterate"]
        if sel.get("keep"):
            binding["keep"] = dict(sel["keep"])
        else:
            binding.pop("keep", None)
        if sel.get("groups"):
            binding["groups"] = [dict(g) for g in sel["groups"]]
        else:
            binding.pop("groups", None)
    return out


def plan_groups(selection: "dict | None", output_names: "list[str]") -> dict:
    """What a for_columns selection will do with these outputs, for the
    Inputs picker: ``{"ok", "mode", "groups": [{"name", "columns"}],
    "overlaps": {column: [group names]}, "error", "selection"}``
    (``selection``: the normalized form the store keeps, when ok).

    Asks scifor's owners (``parse_column_groups`` via ``normalize``,
    ``resolve_column_groups``, ``overlapping_columns``) so the picker shows
    exactly the rule a run applies; the frontend never re-derives it. An
    empty selection (every column, resolved at run time) reports ``mode``
    with no groups. A malformed draft is ``ok: False`` with the reason,
    never an exception: the picker calls this on every edit.
    """
    from scifor.column_selection import (
        COMBINE,
        ColumnGroupsError,
        overlapping_columns,
        parse_column_groups,
        resolve_column_groups,
    )

    outputs = [str(n) for n in (output_names or [])]
    try:
        sel = normalize(selection)
        if not sel or not sel.get("iterate"):
            return {"ok": True, "mode": None, "groups": [], "overlaps": {}, "error": None}
        columns, groups = parse_column_groups(selection_spec(sel))
        if not columns and groups is None:
            # Every column: resolved at run time, so only the mode is known,
            # and it cannot split (scifor raises: data order would pair them).
            if len(outputs) > 1:
                resolve_column_groups([], None, outputs, every_column=True)
            return {"ok": True, "mode": COMBINE, "groups": [], "overlaps": {}, "error": None}
        mode, resolved = resolve_column_groups(columns, groups, outputs or ["output"])
    except ColumnGroupsError as e:
        logger.info("[column_selection] plan_groups: %s", e)
        return {"ok": False, "mode": None, "groups": [], "overlaps": {}, "error": str(e)}
    return {
        "ok": True,
        "mode": mode,
        "groups": [{"name": name, "columns": list(cols)} for name, cols in resolved],
        "overlaps": overlapping_columns(resolved),
        "error": None,
        # What the store will hold for it (groups that add nothing are
        # dropped), so the picker saves exactly that and never loops on a
        # spelling the store rewrites.
        "selection": sel,
    }
