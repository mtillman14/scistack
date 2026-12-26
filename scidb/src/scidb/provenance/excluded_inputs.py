"""Results made from a different set of locations than a run would read now.

A step that runs above the level its input is saved at (a mean over trials)
leaves out the excluded ones (``store.exclusions.drop_rows_below_level``). So
excluding a trial, or including it again, changes what the step reads, and the
result saved before is out of date. ``changed_inputs.replaced_inputs_behind`` cannot see that:
nothing was re-saved.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


def changed_by_exclusions(
    db: "DatabaseManager", record_ids: list[str], location_filter: Any = None
) -> dict[str, str]:
    """``{record_id: why}`` for the records whose own call, or any call
    upstream of them, read a location that is excluded now or missed one that
    has been included again since.

    *location_filter*: the locations a run would read; one it leaves out is
    not a missed one.
    """
    from scidb.provenance import query as pq
    from scidb.run.glue import GLUE_PREFIX
    from scidb.store.exclusions import below_level, governing_exclusions, override_history

    history = override_history(db)
    if not record_ids or not any(not o.included for o in history):
        return {}
    t0 = time.perf_counter()
    duck, keys = db._duck, list(db.dataset_schema_keys)
    made_by, _c, reads, *_rest = pq._build_upstream_closure(duck, record_ids, max_depth=50)
    fn_of = {inv: fn for inv, fn in made_by.values()}

    def sources(inv: str, seen: tuple = ()) -> list[str]:
        """What *inv* read, a glued input as the records the glue read."""
        out = []
        for rid in reads.get(inv, ()):
            via = made_by.get(rid)
            if via is not None and via[1].startswith(GLUE_PREFIX) and via[0] not in seen:
                out += sources(via[0], (*seen, via[0]))
            else:
                out.append(rid)
        return out

    calls = {inv: sources(inv) for inv, fn in fn_of.items() if not fn.startswith(GLUE_PREFIX)}
    levels = pq.iteration_levels_batch(duck, list(calls))
    all_rids = list({r for rids in calls.values() for r in rids} | set(made_by))
    facts = pq.type_and_schema_id_batch(duck, all_rids)
    at = pq._schema_locations(duck, [sid for _t, sid in facts.values()], keys)

    def place(rid: str) -> dict:
        return {k: str(v) for k, v in at.get(facts[rid][1], {}).items()} if rid in facts else {}

    why: dict[str, str] = {}
    read_types = {facts[r][0] for rids in calls.values() for r in rids if r in facts}
    # Read then, excluded now.
    excluded: dict[str, Any] = {}
    for vtype in read_types:
        rids = [r for r in {x for xs in calls.values() for x in xs} if r in facts and facts[r][0] == vtype]
        found = governing_exclusions([place(r) for r in rids], keys, db, outputs=[vtype])
        excluded.update({r: e for r, e in zip(rids, found, strict=True) if e is not None})
    for inv, rids in calls.items():
        if inv not in levels:
            continue
        gone = [r for r in rids if r in excluded and below_level(excluded[r], levels[inv])]
        if gone:
            why[inv] = _words(gone, facts, place, "excluded since this was made")

    # Excluded then, included again now.
    if any(o.included for o in history):
        _included_again(db, calls, levels, made_by, facts, place, location_filter, why)

    out: dict[str, str] = {}
    for rid in record_ids:
        reason = _first_reason(rid, made_by, reads, why)
        if reason:
            out[rid] = reason
    if out:
        Log.info(
            f"[exclusions] {len(out)} of {len(record_ids)} result(s) were made from other "
            f"locations than a run reads now, e.g. {next(iter(out.values()))}"
        )
    Log.debug(
        f"[exclusions] changed_by_exclusions: {len(record_ids)} record(s), {len(calls)} call(s) "
        f"in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return out


def _included_again(db, calls, levels, made_by, facts, place, location_filter, why) -> None:
    from scidb.provenance import query as pq
    from scidb.provenance.status import _utc
    from scidb.store.exclusions import below_level, governing_exclusions

    duck, keys = db._duck, list(db.dataset_schema_keys)
    outputs: dict[str, list[str]] = {}
    for rid, (inv, _fn) in made_by.items():
        outputs.setdefault(inv, []).append(rid)
    saved = pq.saved_at_batch(duck, list(made_by))
    current: dict[str, tuple] = {}
    for inv, rids in calls.items():
        times = [t for t in (_utc(saved.get(r)) for r in outputs.get(inv, ())) if t is not None]
        if inv in why or inv not in levels or not times or not outputs.get(inv):
            continue
        level = levels[inv]
        ran_at = {k: v for k, v in place(outputs[inv][0]).items() if k in level}
        read = {facts[r] for r in rids if r in facts}
        for vtype in {t for t, _sid in read}:
            if vtype not in current:
                sids = list(pq.current_records_by_schema_batch(duck, vtype))
                locs = pq._schema_locations(duck, sids, keys)
                places = [{k: str(v) for k, v in locs.get(s, {}).items()} for s in sids]
                now = governing_exclusions(places, keys, db, outputs=[vtype])
                current[vtype] = (sids, places, now)
            sids, places, now = current[vtype]
            unread = [
                p for sid, p, e in zip(sids, places, now, strict=True)
                if e is None and (vtype, sid) not in read
                and all(p.get(k, v) == v for k, v in ran_at.items())
                and (location_filter is None or location_filter.matches(p))
            ]
            then = governing_exclusions(unread, keys, db, outputs=[vtype], as_of=max(times))
            back = [p for p, e in zip(unread, then, strict=True) if e is not None and below_level(e, level)]
            if back:
                why[inv] = (
                    f"{len(back)} {vtype} location(s) included again since this was made "
                    f"(e.g. {_text(back[0])})"
                )
                break


def _first_reason(rid: str, made_by: dict, reads: dict, why: dict) -> str | None:
    stack, seen = [rid], set()
    while stack:
        r = stack.pop()
        if r in seen or r not in made_by:
            continue
        seen.add(r)
        inv = made_by[r][0]
        if inv in why:
            return why[inv]
        stack.extend(reads.get(inv, ()))
    return None


def _words(rids: list[str], facts: dict, place, what: str) -> str:
    return f"{len(rids)} {facts[rids[0]][0]} location(s) {what} (e.g. {_text(place(rids[0]))})"


def _text(location: dict) -> str:
    return ", ".join(f"{k}={v}" for k, v in location.items())
