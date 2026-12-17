"""What a canvas says about which recorded results are still in use.

scidb decides whether a record was made with a replaced value
(``provenance.query.replaced_inputs``). The declaration answers most of it;
three things only a canvas knows, and it states them here for the runs it starts:

* ``unused``: ``{Parameter: [str(value)]}``, declared values unticked on its
  node;
* ``fed_by``: ``{output variable: {"fn.argument": [Parameter]}}``, the
  Parameter(s) wired into that argument now, whose values are then the ones in
  use, whichever Parameter an older record names;
* ``arguments``: ``{function: [argument]}``, what each function takes now. A
  value an older record passed to any other argument is no longer in use.

A script states nothing, so only the declaration applies to it
(``.claude/plan-replaced-values-do-not-flow.md``, decisions 1 and 2)."""

from __future__ import annotations

import contextvars
import json
from contextlib import contextmanager
from typing import Any, Mapping

from scidb.model.log import Log

_current: contextvars.ContextVar[dict] = contextvars.ContextVar("scidb_canvas_facts", default={})


def current() -> dict:
    """``{"unused": ..., "fed_by": ..., "arguments": ...}`` the calling code runs under; a key
    nothing states is absent."""
    return _current.get()


def _normalize(facts: "Mapping[str, Any] | str | None") -> dict:
    if isinstance(facts, (str, bytes)):
        facts = json.loads(facts) if facts else None
    return {k: facts[k] for k in ("unused", "fed_by", "arguments") if (facts or {}).get(k)}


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
