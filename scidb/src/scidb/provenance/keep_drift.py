"""Is a result filtered by a derived key (``scidb.Keep``) still what that key
says? THE owner of the comparison.

A filtered run records its keys' definitions on the edge
(``intent.selector_json``, ``keep_definitions``). Editing, renaming or
deleting a key, or a key it reads, changes what the filter would keep now, so
the result is out of date, and so is what was made from it. Read by the
expected-invocation prediction (:func:`current_selectors`) and by the step
status (:func:`redefined_batch`); the skip check compares the selectors
themselves, which carry the same definitions.

Not covered: a categorical key whose recorded VALUES changed. That reaches a
result only through the data it was made from.
"""

from __future__ import annotations

from typing import Any

from scidb.model.log import Log
from scidb.provenance.intent import parse_selector, selector_json
from scidb.store.derived_keys import definition_text, derived_keys, full_definition, levels_of

#: Stands for the definition of a key the project no longer has, so no
#: recorded or future invocation matches it.
GONE = {"gone": True}


def _entries(db) -> dict:
    return {entry["name"]: entry for entry in derived_keys(db)}


def _has_keep(selector: Any) -> bool:
    return bool(selector) and '"keep"' in str(selector)


def _now(selection: dict, entries: dict) -> dict:
    return {
        key: full_definition(key, entries) if key in entries else GONE
        for key in selection["keep"]
    }


def current_selectors(db, selectors: "dict[str, str | None] | None") -> dict:
    """*selectors* (``{param: stored JSON}``) with every filter's definitions
    as the project has them now; the same dict when none filters."""
    selectors = selectors or {}
    if not any(_has_keep(s) for s in selectors.values()):
        return selectors
    entries = _entries(db)
    out = dict(selectors)
    for param, stored in selectors.items():
        selection = parse_selector(stored) if _has_keep(stored) else None
        if selection and selection.get("keep"):
            out[param] = selector_json({**selection, "keep_definitions": _now(selection, entries)})
    return out


def _change(selection: dict, entries: dict) -> "str | None":
    """Why the filter would keep something else today, or None."""
    then = selection.get("keep_definitions") or {}
    for key, now in _now(selection, entries).items():
        if now == GONE:
            return f"the derived key {key} it was filtered by no longer exists"
        if now != then.get(key):
            Log.info(
                f"[derived_keys] {key} changed since a run filtered by it: "
                f"{definition_text(then[key]) if then.get(key) else '(not recorded)'} -> {definition_text(now)}"
            )
            return f"the derived key {key} it was filtered by has changed"
        levels = levels_of(entries[key])
        if levels is not None and selection["keep"][key] not in levels:
            return f"the derived key {key} is no longer ever {selection['keep'][key]}"
    return None


def changed_invocations(db) -> "dict[str, str]":
    """``{invocation_id: why}`` of the recorded calls that filtered by a
    derived key which has changed since."""
    from scidb.provenance import query as pq

    edges = pq.filtered_edges(db._duck)
    if not edges:
        return {}
    entries = _entries(db)
    judged: dict[str, str | None] = {}
    changed: dict[str, str] = {}
    for invocation, _param, stored in edges:
        if stored not in judged:
            selection = parse_selector(stored)
            judged[stored] = _change(selection, entries) if selection and selection.get("keep") else None
        if judged[stored]:
            changed.setdefault(invocation, judged[stored])
    return changed


def redefined_batch(db, record_ids) -> "dict[str, str]":
    """``{record_id: why}`` for each record that one of
    :func:`changed_invocations` made, or that was made from one."""
    from scidb.provenance import query as pq

    changed = changed_invocations(db) if record_ids else {}
    return pq.made_through_batch(db._duck, record_ids, changed) if changed else {}
