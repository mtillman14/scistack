"""Display-only parameters: THE owner of "which constants are not identity".

A function may declare, as a plain attribute, the parameters that only
change how its output LOOKS (a figure's title or axis labels)::

    def plot_x(y, filename, title=None):
        ...
    plot_x.display_params = ("title",)

Such a value is still passed to the function. Only its identity role
differs (docs/claude/display-only-parameters.md):

- it is NOT in ``__constants`` (so not in ``call_id``) and NOT a branch
  param (so editing it never adds a variant);
- it IS in the config keys as ``__display`` (so ``record_id`` moves and the
  newer record wins the latest collapse), and it is an edge of the
  invocation (so ``invocation_id`` moves too, and every backward reader that
  rebuilds the id from stored edges agrees).

Rule: never declare a parameter display-only if it changes the drawn data —
the new record would silently replace a result that was valid. Only
generated plot functions declare it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

#: The config key holding ``{param: value}`` of the display-only constants.
DISPLAY_KEY = "__display"


def display_params(fn: Callable | None) -> frozenset[str]:
    """The parameter names *fn* declares display-only (``fn.display_params``),
    looking through a lineage/plot wrapper (``.fcn`` / ``__wrapped__``)."""
    seen = 0
    cur = fn
    while cur is not None and seen < 4:
        declared = getattr(cur, "display_params", None)
        if declared:
            if isinstance(declared, str):
                declared = (declared,)
            return frozenset(str(p) for p in declared)
        cur = getattr(cur, "fcn", None) or getattr(cur, "__wrapped__", None)
        seen += 1
    return frozenset()


def split_constants(
    fn: Callable | None, constants: Mapping[str, Any]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """``(identity, display)``: *constants* split by :func:`display_params`."""
    names = display_params(fn)
    identity = {k: v for k, v in constants.items() if k not in names}
    display = {k: constants[k] for k in sorted(constants) if k in names}
    return identity, display


#: The selector a display-only constant's invocation edge carries. It is how
#: every backward reader (``provenance.query.invocation_edges_batch``) tells a
#: display-only edge from an identity constant, and it is part of the edge, so
#: the invocation id is the same forward and backward by construction.
DISPLAY_SELECTOR = '{"display": true}'


def is_display_selector(selector) -> bool:
    """Whether *selector* marks a display-only constant edge."""
    return selector == DISPLAY_SELECTOR
