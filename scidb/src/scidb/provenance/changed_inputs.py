"""What changed since a result was made: which variable, when, and which steps
have to run again, in order, before this one.

THE owner of "is this result behind its inputs, and why"
(``status.variable_status``). Two ways of being behind, both at any distance
upstream:

* **replaced** (:func:`replaced_inputs_behind`): a record the result was made
  from is no longer the current one of its variant. The GUI case, 2026-12-23:
  ``read_excel`` ran again and saved 130 for 91, after the figure was drawn.
* **unread** (:func:`unread_behind`): a step further back ran with another
  Parameter value, so a version of its output is there that nothing in between
  has read. It replaces nothing. The step right after it was already told
  (``status._unread_inputs``); every step past that one said "succeeded" until
  2026-12-26.

:class:`Change` names the nearest thing that changed, not the first: once
``estimate_vo2max`` has run again, it is ``Estimated_VO2max`` that changed.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Iterable

from scidb.model.log import Log


@dataclass(frozen=True)
class Change:
    """*variable* has something newer than the result was made from.
    ``changed_at``: when that was saved, local ISO text. ``steps``: the steps
    between it and the one judged, nearest to it first."""

    variable: str
    changed_at: "str | None" = None
    steps: tuple[str, ...] = ()


def _merge(found: "dict[tuple, Change]", changes: Iterable[Change], step: "str | None" = None) -> None:
    for c in changes:
        c = replace(c, steps=(*c.steps, step)) if step else c
        found.setdefault((c.variable, c.steps), c)


# ---------------------------------------------------------------------------
# Replaced records
# ---------------------------------------------------------------------------


def replaced_inputs_behind(duck, record_ids, max_depth: int = 50) -> "dict[str, tuple[Change, ...]]":
    """``{record_id: changes}``; empty when everything it was made from is
    still current.

    Rules, unchanged from the yes/no walk this grew from:

    * glue records are walked through, never tested: a virtual ``__glue__``
      record has no save, and would read as replaced;
    * a hand-saved record ends the walk: nothing it was made from can be stale;
    * a record that is its own input is stable.
    """
    from scidb.provenance import query as pq

    seeds = list(dict.fromkeys(record_ids))
    if not seeds:
        return {}
    made_by: dict = {}
    reads: dict = {}
    types: dict = {}
    #: ``{record: its current one}`` of each record that was replaced (None: gone).
    now: dict = {}
    seen: set = set()
    pending = seeds
    while pending:  # again for the records that replaced one: are they up to date?
        rec_to_inv, _c, inv_inputs, _h, _o, _t = pq._build_upstream_closure(duck, pending, max_depth)
        seen.update(pending)
        made_by.update(rec_to_inv)
        reads.update(inv_inputs)
        used = [r for r in dict.fromkeys(r for rids in inv_inputs.values() for r in rids) if r not in types]
        if not used:
            break
        found = pq.record_places(duck, used)
        types.update({r: found[r][0] if r in found else None for r in used})
        testable = [r for r in used if types[r] not in pq.GLUE_RECORD_TYPES]
        latest = pq.latest_at_location_batch(duck, testable)
        newer = {r: latest[r]["latest_variant"] for r in testable if r in latest and pq._is_superseded(r, latest[r])}
        now.update(newer)
        pending = [r for r in dict.fromkeys(newer.values()) if r is not None and r not in seen]
    saved = pq.saved_at_batch(duck, [r for r in now.values() if r is not None])

    # A hand save replaces a result without being its next version.
    by_hand = pq.newest_save_at_batch(duck, [r for r, current in now.items() if current is None])

    memo: dict = {}

    def behind(rid: str, stack: set) -> "tuple[Change, ...]":
        if rid in memo:
            return memo[rid]
        inv = made_by.get(rid)
        if rid in stack or inv is None:
            return ()
        stack.add(rid)
        out: dict[tuple, Change] = {}
        for r in reads.get(inv[0], ()):
            if types.get(r) in pq.GLUE_RECORD_TYPES:
                _merge(out, behind(r, stack))
                continue
            current = now.get(r) if r in now else r
            above = behind(current, stack) if current is not None else ()
            if above:
                _merge(out, above, made_by[current][1])
            elif r in now:
                _merge(out, [Change(str(types.get(r) or "an input"), saved.get(current) or by_hand.get(r))])
        stack.discard(rid)
        memo[rid] = tuple(out.values())
        return memo[rid]

    if now:
        Log.debug(f"[changed] {len(now)} of {len(types)} input record(s) were replaced since")
    return {seed: behind(seed, set()) for seed in seeds}


# ---------------------------------------------------------------------------
# Versions nothing in between has read
# ---------------------------------------------------------------------------


def unread_behind(db, variable: str, _memo: "dict | None" = None, _stack: "frozenset" = frozenset()) -> dict:
    """``{schema_id: changes}``: where the current records of *variable* were
    made without a current version of something upstream.

    One place is judged as a whole: a step that ran with both values of a
    Parameter on purpose has read both, however few of its results a later
    step uses. Only what its NEWEST result read counts, so a step that has
    since been wired to another variable is not held to the old one. "Current"
    is what an unnamed load returns.

    Read once per variable in a canvas build (``query._shared_read``)."""
    from scidb.provenance.query import _shared_read

    memo = _memo if _memo is not None else {}
    if variable in memo:
        return memo[variable]
    if variable in _stack:
        return {}
    memo[variable] = _shared_read(
        db._duck, "unread_behind", variable, lambda: _read_unread(db, variable, memo, _stack | {variable})
    )
    return memo[variable]


def current_by_place(db, variable: str) -> dict:
    """``{schema_id: [record_id]}`` of what an unnamed load of *variable* returns."""
    from scidb.provenance.query import _shared_read, current_records_by_schema_batch
    from scidb.store.variant_pins import default_records_by_schema

    found = default_records_by_schema(db, variable)
    if found is not None:
        return found
    return _shared_read(
        db._duck, "current_records", variable, lambda: current_records_by_schema_batch(db._duck, variable)
    )


def _read_unread(db, variable: str, memo: dict, stack: frozenset) -> dict:
    from scidb.provenance import query as pq
    from scidb.provenance.status import _read_by

    t0 = time.perf_counter()
    duck = db._duck
    here = pq.current_records_by_schema_batch(duck, variable)
    made_by = pq.producing_invocation_batch(duck, [r for rids in here.values() for r in rids])
    if not made_by:
        return {}
    read_by = _read_by(duck, [inv for inv, _fn, _hash in made_by.values()])
    if not any(read_by.values()):
        return {}
    saved = pq.saved_at_batch(duck, list(made_by))
    current: dict[str, dict] = {}
    out: dict = {}
    for sid, rids in here.items():
        by_step: dict[str, list[str]] = {}
        for r in rids:
            if r in made_by:
                by_step.setdefault(made_by[r][1], []).append(r)
        found: dict[tuple, Change] = {}
        for step, made in by_step.items():
            newest = max(made, key=lambda r: (str(saved.get(r) or ""), r))
            for place in read_by.get(made_by[newest][0], {}):
                source, at = place
                if source not in memo:
                    unread_behind(db, source, memo, stack)
                above = memo.get(source, {}).get(at, ())
                if above:
                    _merge(found, above, step)
                    continue
                read = set().union(*(read_by.get(made_by[r][0], {}).get(place, ()) for r in made))
                if source not in current:
                    current[source] = current_by_place(db, source)
                unread = set(current[source].get(at, ())) - read
                if unread:
                    when = max((str(t) for t in pq.saved_at_batch(duck, sorted(unread)).values() if t), default=None)
                    _merge(found, [Change(source, when, (step,))])
        if found:
            out[sid] = tuple(found.values())
    Log.debug(
        f"[changed] {variable}: {len(out)} of {len(here)} place(s) made without a current version "
        f"of something upstream, in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return out


# ---------------------------------------------------------------------------
# In words
# ---------------------------------------------------------------------------


def steps_to_run(changes: Iterable[Change]) -> "list[str]":
    """Every step to run before the one judged, in the order to run them."""
    far: dict[str, int] = {}
    for c in changes:
        for i, step in enumerate(c.steps):
            far[step] = max(far.get(step, 0), len(c.steps) - i)
    return sorted(far, key=lambda s: -far[s])


def clock(ts: "str | None", *, beside: "str | None" = None) -> str:
    """``13:34``; with its date unless that is today, or *beside*'s date."""
    try:
        at = datetime.fromisoformat(str(ts))
        day = datetime.fromisoformat(str(beside)).date() if beside else datetime.now().date()
    except ValueError:
        return ""
    return f"{at:%H:%M}" if at.date() == day else f"{at:%Y-%m-%d %H:%M}"


def change_text(changes: "Iterable[Change]", *, made_at: "str | None" = None, made: str = "this was made") -> str:
    """``Distance_6MWT changed at 13:34, 2 steps before this one. Run
    estimate_vo2max, then this step.``; right before this step, what is
    compared is said instead: ``…, after this was made (13:22)``."""
    changes = list(changes)
    names = list(dict.fromkeys(c.variable for c in changes))
    text = f"{_and(names)} changed"
    times = {c.changed_at for c in changes if c.changed_at}
    latest = max(times, default=None)
    if latest and clock(latest):
        text += f" at {clock(latest)}" if len(names) == 1 else f" (last at {clock(latest)})"
    steps = steps_to_run(changes)
    if not steps:
        then = clock(made_at, beside=latest) if made_at else ""
        return f"{text}, after {made}" + (f" ({then})" if then else "")
    away = {len(c.steps) + 1 for c in changes}
    where = f"{away.pop()} steps before this one" if len(away) == 1 else "in earlier steps"
    return f"{text}, {where}. {run_text(steps)}"


def run_text(steps: "Iterable[str]") -> str:
    """``Run a, then b, then this step.``"""
    return f"Run {', then '.join([*steps, 'this step'])}."


def _and(names: "list[str]") -> str:
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"
