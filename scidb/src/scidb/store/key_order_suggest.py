"""THE owner of SUGGESTED schema key orders, read from PathInput templates.

``.claude/plan-suggest-key-order.md``. A suggestion is only a proposal: storing
an order is ``scidb.store.key_orders`` (scoped orders) and
``change_schema_keys`` (the default). Key order is display only, so applying a
suggestion rewrites no table and re-runs nothing.

The rule (:func:`suggest_order`, pure):

1. In one template a placeholder's rank is ``(folder depth, position within
   its segment)``: ``{subject}/{session}/{task}_{trial}.csv`` says subject,
   session, task, trial. Each template gives "a before b" pairs between its
   schema-key placeholders. Other placeholders are reported, not placed.
2. Templates that disagree on a pair are a CONFLICT: reported with the
   templates on each side, never voted. The pair keeps the default order.
3. Keys no template names go to the BOTTOM (user decision 2026-12-06: ``cycle``
   is in no ``{subject}/{trial}.ext`` because one file holds many cycles).
4. Planning keys go to the TOP when the templates don't name them (constant
   across a group's files, so the coarsest key there). In a scoped
   suggestion the scope's own keys come first.
5. The default must respect the tree (parents before children); a template
   pair against the tree is a ``tree`` conflict and the tree wins. A scoped
   order is a display preset and is not held to the tree.
6. Ties go by the current default order, so a suggestion never shuffles keys
   it knows nothing about.
"""

from __future__ import annotations

import re
import string
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

#: ``(label, template text)``: one PathInput template (an ``EachOf`` is one
#: per alternative); the label names it in conflicts.
Template = "tuple[str, str]"

_SEGMENT_SPLIT = re.compile(r"[\\/]")


def ranked_placeholders(template: str) -> list[str]:
    """The template's placeholder names in rank order (folder depth, then
    left to right), each once (its first occurrence)."""
    out: list[str] = []
    for segment in _SEGMENT_SPLIT.split(str(template)):
        try:
            parsed = list(string.Formatter().parse(segment))
        except ValueError:  # an unbalanced brace: no placeholders read here
            Log.debug(f"[key_order_suggest] unparsable segment {segment!r} in {template!r}")
            continue
        for _lit, field, _spec, _conv in parsed:
            if field and field not in out:
                out.append(field)
    return out


def _pairs(ranked: Sequence[str]) -> "list[tuple[str, str]]":
    return [(a, b) for i, a in enumerate(ranked) for b in ranked[i + 1:]]


def suggest_order(
    templates: "Sequence[tuple[str, str]]",
    *,
    default: Sequence[str],
    parent_of: "Mapping[str, str | None] | None" = None,
    planning: Sequence[str] = (),
    scope: "Mapping[str, Any] | None" = None,
) -> dict:
    """The suggested order of *default*'s keys from *templates*.

    *scope* None is the DEFAULT suggestion (held to the tree *parent_of*);
    a scope (``{"task": "10MWT"}``) is that planning group's (scope keys first,
    no tree). Returns ``{order, conflicts, top, unnamed, unknown_placeholders,
    sources}``; each conflict is ``{a, b, kind, a_first, b_first}`` (labels of
    the templates on each side, or ``["tree"]``)."""
    keys = list(default)
    position = {k: i for i, k in enumerate(keys)}
    votes: dict[tuple[str, str], list[str]] = {}
    unknown: dict[str, list[str]] = {}
    named: set[str] = set()
    sources: list[str] = []
    for label, text in templates:
        ranked = ranked_placeholders(text)
        bad = [p for p in ranked if p not in position]
        if bad:
            unknown[label] = bad
        known = [p for p in ranked if p in position]
        named.update(known)
        sources.append(label)
        for pair in _pairs(known):
            votes.setdefault(pair, []).append(label)
        Log.debug(f"[key_order_suggest] {label}: {text!r} -> {known}")

    conflicts: list[dict] = []
    edges: set[tuple[str, str]] = set()
    for (a, b), labels in votes.items():
        if (b, a) in votes:
            if position[a] < position[b]:  # report each conflicting pair once
                conflicts.append(
                    {"a": a, "b": b, "kind": "templates", "a_first": sorted(labels), "b_first": sorted(votes[(b, a)])}
                )
            continue
        edges.add((a, b))

    if scope is None and parent_of:
        for child, parent in parent_of.items():
            if not parent or parent not in position or child not in position:
                continue
            if (child, parent) in edges:
                edges.discard((child, parent))
                conflicts.append(
                    {"a": parent, "b": child, "kind": "tree", "a_first": ["tree"], "b_first": sorted(votes[(child, parent)])}
                )
            edges.add((parent, child))

    planning_set = set(planning)
    top = [
        k for k in keys
        if (scope and k in scope) or (k in planning_set and k not in named)
    ]
    unnamed = [k for k in keys if k not in named and k not in top]
    band = {k: 0 if k in top else 2 if k in unnamed else 1 for k in keys}
    if scope:  # the scope keys lead even when a template names them
        edges = {(a, b) for a, b in edges if b not in scope}

    order = _sort(keys, edges, lambda k: (band[k], position[k]), conflicts)
    for c in conflicts:
        Log.info(
            f"[key_order_suggest] conflict ({c['kind']}): {c['a']} before {c['b']} in {c['a_first']}, "
            f"after it in {c['b_first']}"
        )
    return {
        "order": order,
        "conflicts": conflicts,
        "top": top,
        "unnamed": unnamed,
        "unknown_placeholders": unknown,
        "sources": sources,
    }


def _sort(keys: list[str], edges: "set[tuple[str, str]]", rank, conflicts: list[dict]) -> list[str]:
    """Kahn's sort, picking the lowest *rank* among the ready keys. A cycle
    (template pairs chaining against the tree) is broken at its lowest-rank
    key and reported."""
    incoming = {k: {a for a, b in edges if b == k} for k in keys}
    out: list[str] = []
    remaining = list(keys)
    while remaining:
        ready = [k for k in remaining if not (incoming[k] & set(remaining))]
        if not ready:
            pick = min(remaining, key=rank)
            blockers = sorted(incoming[pick] & set(remaining))
            conflicts.append({"a": pick, "b": ", ".join(blockers), "kind": "cycle", "a_first": [], "b_first": []})
        else:
            pick = min(ready, key=rank)
        out.append(pick)
        remaining.remove(pick)
    return out


# --- stage B: the templates and groups a database has -----------------------


def auto_order_name(scope: "Mapping[str, Any]") -> str:
    """The name a suggested scoped order is stored under: ``task=10MWT``.
    Applying again replaces an order of this name; orders the user named
    are never touched."""
    return ", ".join(f"{k}={scope[k]}" for k in sorted(scope))


def recorded_path_inputs(db: "DatabaseManager") -> "list[dict]":
    """``[{name, template, scopes}]`` for every PathInput a run recorded.

    *scopes* are the planning-key values of the locations its calls saved at,
    projected onto the planning keys its template does NOT name (a key the
    template names varies across its files, so it is not what makes a group).
    A spec stored with only a name has ``template`` None."""
    from scidb.provenance import query as pq
    from scidb.provenance.graph import parse_path_input_spec
    from scidb.store.key_roles import planning_keys

    duck = db._duck
    planning = [k for k in planning_keys(db) if k in db.dataset_schema_keys]
    inv_ids = [r[0] for r in duck.fetchall("SELECT invocation_id FROM _invocation")]
    edges = pq.invocation_edges_batch(duck, inv_ids) if inv_ids else {}
    by_spec: dict[tuple, dict] = {}
    consumers: dict[tuple, list[str]] = {}
    for inv_id, e in edges.items():
        for spec in (e.get("path_inputs") or {}).values():
            info = parse_path_input_spec(spec)
            if not info or not info.get("name"):
                continue
            key = (info["name"], info.get("template"))
            by_spec.setdefault(key, {"name": info["name"], "template": info.get("template"), "scopes": []})
            consumers.setdefault(key, []).append(inv_id)

    for key, entry in by_spec.items():
        named = set(ranked_placeholders(entry["template"] or ""))
        scope_keys = [k for k in planning if k not in named]
        if not scope_keys or entry["template"] is None:
            continue
        ids = consumers[key]
        cols = ", ".join(f's."{k}"' for k in scope_keys)
        marks = ", ".join("?" for _ in ids)
        rows = duck.fetchall(
            f"SELECT DISTINCT {cols} FROM _invocation_output io "  # noqa: S608
            "JOIN _record r ON r.record_id = io.output_record_id "
            "JOIN _schema s ON s.schema_id = r.schema_id "
            f"WHERE io.invocation_id IN ({marks})",
            ids,
        )
        for row in rows:
            scope = {k: v for k, v in zip(scope_keys, row) if v is not None}
            if scope and scope not in entry["scopes"]:
                entry["scopes"].append(scope)
    out = list(by_spec.values())
    Log.debug(f"[key_order_suggest] recorded PathInputs: {out}")
    return out


def suggest_key_orders(
    db: "DatabaseManager",
    extra_templates: "Mapping[str, Sequence[str]] | None" = None,
) -> dict:
    """The suggested default order and one per planning group.

    *extra_templates* is ``{PathInput name: [template, ...]}`` for PathInputs
    known outside the database (the GUI's declared ones; an ``EachOf`` gives
    several). A recorded spec stored without its template takes its template
    from here by name; a declared PathInput no run recorded counts toward the
    default only (its group is unknown).

    Returns ``{default, groups: [{scope, name, suggestion, stored,
    same_as_default}], planning_keys, declared_only}``."""
    from scidb.store import key_orders as ko
    from scidb.store.key_roles import planning_keys

    extra = {str(n): [str(t) for t in ts] for n, ts in (extra_templates or {}).items()}
    keys = list(db.dataset_schema_keys)
    planning = [k for k in planning_keys(db) if k in keys]
    recorded = recorded_path_inputs(db)

    all_templates: list[tuple[str, str]] = []
    by_scope: dict[str, dict] = {}
    recorded_names = set()
    for entry in recorded:
        name = entry["name"]
        recorded_names.add(name)
        texts = [entry["template"]] if entry["template"] else extra.get(name, [])
        if not texts:
            Log.debug(f"[key_order_suggest] {name}: recorded without a template; skipped")
            continue
        labelled = _labelled(name, texts)
        for t in labelled:
            if t not in all_templates:
                all_templates.append(t)
        for scope in entry["scopes"]:
            group = by_scope.setdefault(auto_order_name(scope), {"scope": scope, "templates": []})
            group["templates"] += [t for t in labelled if t not in group["templates"]]
    declared_only = sorted(n for n in extra if n not in recorded_names)
    for name in declared_only:
        all_templates += [t for t in _labelled(name, extra[name]) if t not in all_templates]

    default = suggest_order(all_templates, default=keys, parent_of=db.schema_tree.parent_of, planning=planning)
    stored = {o["name"]: o for o in ko.key_orders(db)}
    groups = []
    for name, group in sorted(by_scope.items()):
        s = suggest_order(group["templates"], default=keys, planning=planning, scope=group["scope"])
        saved = stored.get(name)
        groups.append({
            "scope": group["scope"],
            "name": name,
            "suggestion": s,
            "stored": ko.complete(saved["keys"], keys) if saved else None,
            "same_as_default": s["order"] == default["order"],
        })
    Log.info(
        f"[key_order_suggest] {len(all_templates)} template(s) ({len(recorded)} recorded PathInput(s), "
        f"{len(declared_only)} declared only), {len(groups)} group(s); default {default['order']}"
        + "".join(f"; {g['name']}: {g['suggestion']['order']}" for g in groups)
    )
    return {"default": default, "groups": groups, "planning_keys": planning, "declared_only": declared_only}


def _labelled(name: str, texts: Sequence[str]) -> "list[tuple[str, str]]":
    if len(texts) == 1:
        return [(name, texts[0])]
    return [(f"{name}#{i + 1}", t) for i, t in enumerate(texts)]


# --- stage C: applying (possibly edited) suggestions ---------------------------


def apply_key_order_suggestion(
    db: "DatabaseManager",
    *,
    default: "Sequence[str] | None" = None,
    groups: "Sequence[Mapping[str, Any]]" = (),
) -> dict:
    """Store what the user ticked, as it stands (a suggestion, or their edit
    of it): each of *groups* (``{scope, keys}``) as the scoped order named
    :func:`auto_order_name`, then *default* as the dataset's key order.

    Every rule is the one that stores it: ``key_orders.set_key_order`` for a
    group, ``change_schema_keys`` for the default (which must keep the key set
    and respect the tree). A changed default CLOSES the database, as every
    key change does; ``closed`` in the result says so. Returns
    ``{groups: [names], default: keys | None, closed}``."""
    from scifor.schema import SchemaTree

    from scidb.store.key_orders import KeyOrderRefused, set_key_order
    from scidb.store.schema_keys_change import change_schema_keys

    new_default = None
    if default is not None:
        new_default = [str(k) for k in default]
        current = list(db.dataset_schema_keys)
        if sorted(new_default) != sorted(current):
            raise _refused(
                KeyOrderRefused,
                f"The default order must list every schema key once: got {new_default}, "
                f"keys are {current}. Add or delete keys in the key list instead.",
            )
        try:
            tree = SchemaTree.from_parents(new_default, db.schema_tree.parent_of)
        except ValueError as exc:
            raise _refused(
                KeyOrderRefused,
                f"The default order must keep each key below its parent ({exc}). "
                "Re-parent in the key list first, or order a planning group instead.",
            ) from exc
        if new_default == current:
            new_default = None

    names = []
    for group in groups:
        scope = dict(group["scope"])
        name = auto_order_name(scope)
        set_key_order(name, list(group["keys"]), scope=scope, db=db)
        names.append(name)

    closed = False
    if new_default is not None:
        change_schema_keys(db, tree, reason="suggested key order")
        closed = True
    Log.info(f"[key_order_suggest] applied default={new_default} groups={names}")
    return {"groups": names, "default": new_default, "closed": closed}


def _refused(cls, msg: str):
    Log.warn(f"[key_order_suggest] refused: {msg}")
    return cls(msg)
