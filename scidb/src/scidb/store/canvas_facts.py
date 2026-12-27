"""What a canvas says about which recorded results are still in use.

scidb decides whether a record was made with a replaced value
(``provenance.query.replaced_inputs``). The declaration answers most of it;
the rest only a canvas knows, and it states it here for the runs it starts:

* ``unused``: ``{output variable: {Parameter: [str(value)]}}``, declared values
  the tab does not use to make that variable; under ``"*"``, for any variable
  not named (:func:`unused_values`). By variable because each tab picks its own
  values of one Parameter: "Demographics" is unused in the MMT tab's sheets, and
  still in use for the table another tab reads from it;
* ``fed_by``: ``{output variable: {"fn.argument": [Parameter]}}``, the
  Parameter(s) wired into that argument now, whose values are then the ones in
  use, whichever Parameter an older record names;
* ``arguments``: ``{function: [argument]}``, what each function takes now. A
  value an older record passed to any other argument is no longer in use;
* ``makers``: ``{variable: [{"step", "locations", "inputs"}]}``, the steps that
  make each variable, what each selects now, and what it reads. Only for
  explaining an input with no data (``provenance.left_out``); it never
  narrows a run.

A script states nothing, so only the declaration applies to it
(``.claude/plan-replaced-values-do-not-flow.md``, decisions 1 and 2)."""

from __future__ import annotations

import contextvars
import json
from contextlib import contextmanager
from typing import Any, Mapping

from scidb.model.log import Log

KEYS = ("unused", "fed_by", "arguments", "makers")

_current: contextvars.ContextVar[dict] = contextvars.ContextVar("scidb_canvas_facts", default={})


def current() -> dict:
    """The facts (:data:`KEYS`) the calling code runs under; a key nothing
    states is absent."""
    return _current.get()


def unused_values(facts: dict, output: str, parameter: str) -> "list[str]":
    """The values of *parameter* no longer in use for the variable *output*."""
    unused = facts.get("unused") or {}
    by_name = unused.get(output) or {}
    return by_name[parameter] if parameter in by_name else (unused.get("*") or {}).get(parameter, [])


def _normalize(facts: "Mapping[str, Any] | str | None") -> dict:
    if isinstance(facts, (str, bytes)):
        facts = json.loads(facts) if facts else None
    return {k: facts[k] for k in KEYS if (facts or {}).get(k)}


@contextmanager
def within(facts: "Mapping[str, Any] | None"):
    """Run the body under *facts*."""
    token = _current.set(_normalize(facts))
    try:
        yield
    finally:
        _current.reset(token)


def set_ambient(facts: "Mapping[str, Any] | str | None") -> None:
    """Set (or clear, with ``None``) the facts for later runs on this thread:
    for MATLAB, which cannot use ``with``. *facts* may be JSON text."""
    _current.set(_normalize(facts))
    Log.info(f"[canvas] unused values: {current().get('unused') or '(none)'}")
