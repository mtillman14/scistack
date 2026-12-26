"""Which earlier step leaves a location out, when an input has nothing there.

A step follows the location selections of the steps before it, but only where
its input has no data: ``estimate_vo2max`` leaves out minutes 1-5, so
``plot_vo2max`` has nothing to draw there and nothing to do (user decision D5,
2026-12-26). Where the input does have data the step runs, whatever an earlier
step selects now: this never narrows a run.

What each step selects is a canvas's setting, which scidb does not hold. The
canvas states it (``scidb.store.canvas_facts``, ``makers``), as it is set NOW:
a selection that is lifted stops counting at once. A script states none.
Read by the status (``status.variable_status``) and by a run's own record
(``foreach_prepare._leave_out_missing_inputs``), so the two agree.
"""

from __future__ import annotations

from typing import Iterable

from scifor.locations import LocationFilter


def left_out_by(variable: str, location: dict) -> "tuple[str, ...]":
    """The steps whose own selection keeps *variable* from being made at
    *location*, or ``()``. With several steps making it, all of them must leave
    the location out. A step that would run there but whose input an earlier
    step leaves out counts too, through any number of steps."""
    from scidb.store import canvas_facts

    makers = canvas_facts.current().get("makers") or {}
    return _left_out(variable, location, makers, frozenset()) if makers else ()


def _left_out(variable: str, location: dict, makers: dict, seen: frozenset) -> "tuple[str, ...]":
    steps = makers.get(variable) or ()
    if not steps or variable in seen:
        return ()
    names: dict[str, None] = {}
    for step in steps:
        if not LocationFilter.of(step.get("locations")).matches(location):
            names[step["step"]] = None
            continue
        above = [_left_out(v, location, makers, seen | {variable}) for v in step.get("inputs") or ()]
        found = next((a for a in above if a), ())
        if not found:
            return ()
        names.update(dict.fromkeys(found))
    return tuple(names)


def first_left_out(variables: Iterable[str], location: dict) -> "tuple[str, ...]":
    """:func:`left_out_by` of the first of *variables* that is left out."""
    return next((by for v in variables if (by := left_out_by(v, location))), ())


def left_out_words(steps: Iterable[str], count: int) -> str:
    """``10 not selected: estimate_vo2max leaves them out``."""
    names = list(dict.fromkeys(steps))
    return (
        f"{count} not selected: {' and '.join(names)} leave{'s' if len(names) == 1 else ''} "
        f"{'it' if count == 1 else 'them'} out"
    )
