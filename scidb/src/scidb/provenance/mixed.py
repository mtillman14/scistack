"""One call's place holding results of more than one save.

THE owner of "is this mixed?" and its wording (2026-12-21,
``.claude/plan-mixed-cycles-warning.md``). A step that returns several results
per call (a trial split into gait cycles) replaces only the ones it returns
again. What else was there stays current, so the next step reads both:

* **two functions** saved at one place: every result of both is current;
* **one function** ran again and returned fewer: the rest are left over from
  an earlier run.

Only current records count (``scidb_current_record()``): deleted, cleared and
replaced results never do, nor do hand saves or excluded locations. Several
Parameter values at one place are variants, not a mix: records are compared
within one ``variant_key``, which names input locations and constants but not
the code or the input records, so an upstream re-run does not split it.

Read by ``status.step_status`` (chip and notes), the run report and the log
line after a save.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager


@dataclass(frozen=True)
class MixedSave:
    """One place (the location a call ran at) whose results are mixed."""

    variable: str
    location: dict
    #: ``{function: [saved location below the place, ...]}``, newest save first.
    saved: dict[str, list[dict]]
    #: ``{function: [...]}``: the part of ``saved`` its newest run there did not save.
    leftover: dict[str, list[dict]]
    #: Every record but the newest save's: what the clean-up deletes.
    leftover_ids: tuple[str, ...]
    invocation_ids: frozenset[str] = field(repr=False, default=frozenset())

    def text(self) -> str:
        """THE sentence: what is there, and that the next step reads it."""
        at = ", ".join(f"{k}={v}" for k, v in self.location.items()) or "the whole dataset"
        if len(self.saved) > 1:
            who = " and ".join(_with_values(fn, locs) for fn, locs in self.saved.items())
            what = f"{self.variable} at {at} holds results from {who}"
        else:
            fn = next(iter(self.saved))
            what = (
                f"{self.variable} at {at}: {_values(self.leftover[fn]) or 'some results'} "
                f"left over from an earlier run of {fn}"
            )
        return f"{what}. The next step reads all of them."

    def to_dict(self) -> dict:
        return {
            "variable": self.variable,
            "location": dict(self.location),
            "functions": list(self.saved),
            "text": self.text(),
            "leftover_ids": list(self.leftover_ids),
        }


def mixed_saves(db: "DatabaseManager", variable: str) -> list[MixedSave]:
    """The mixed places of *variable*, in schema order; [] when there are none."""
    from scidb.model.figure_identity import is_figure_type
    from scidb.provenance import query as pq

    if is_figure_type(variable):
        return []  # no step reads a figure
    return pq._shared_read(db._duck, "mixed_saves", variable, lambda: _read(db, variable))


def notes_of(found: Iterable[MixedSave]) -> list[str]:
    """One sentence per variable: its first place, and how many more."""
    by_var: dict[str, list[MixedSave]] = {}
    for m in found:
        by_var.setdefault(m.variable, []).append(m)
    return [
        ms[0].text() + (f" The same at {len(ms) - 1} more." if len(ms) > 1 else "")
        for ms in by_var.values()
    ]


def cleanup_of(db: "DatabaseManager", variable: str) -> dict | None:
    """What the Data view offers to delete, or None when nothing is mixed:
    everything at the mixed places but each one's newest save."""
    found = mixed_saves(db, variable)
    if not found:
        return None
    return {
        "places": len(found),
        "notes": notes_of(found),
        "keeps": sorted({next(iter(m.saved)) for m in found}),
        "leftover_ids": sorted({r for m in found for r in m.leftover_ids}),
    }


def warn_after_save(db: "DatabaseManager", variables: Iterable[str], invocation_ids: set) -> None:
    """Say it in the log right after a run saved part of a mix. Never fails the run."""
    for variable in dict.fromkeys(variables):
        try:
            for note in notes_of(
                m for m in mixed_saves(db, variable) if m.invocation_ids & invocation_ids
            ):
                Log.warn(f"[mixed] {note}")
        except Exception as e:
            Log.warn(f"[mixed] {variable} not checked: {type(e).__name__}: {e}")


@dataclass(frozen=True)
class _Saved:
    record_id: str
    fn: str
    variant: str
    invocation_id: str
    at: str
    location: dict


def _read(db: "DatabaseManager", variable: str) -> list[MixedSave]:
    from scidb.provenance import query as pq
    from scidb.store.exclusions import governing_exclusions

    t0 = time.perf_counter()
    duck, keys = db._duck, list(db.dataset_schema_keys)
    rows = pq.current_pipeline_records(duck, variable)
    if len(rows) < 2:
        return []
    levels = pq.iteration_levels_batch(duck, [r[2] for r in rows])
    locations = pq._schema_locations(duck, [r[1] for r in rows], keys)

    # A place is where a call ran, or, for functions that ran at different
    # levels, one saved location both wrote.
    places: dict[tuple, list] = {}
    for row in rows:
        loc = locations.get(row[1], {})
        level = levels.get(row[2])
        ran_at = loc if level is None else {k: loc[k] for k in keys if k in level and k in loc}
        for place in {tuple(ran_at.items()), tuple(loc.items())}:
            places.setdefault(place, []).append((row, loc))
    crowded = {p: rs for p, rs in places.items() if len(rs) > 1}
    if not crowded:
        return []

    needed = list({row[0]: (row, loc) for rs in crowded.values() for row, loc in rs}.values())
    excluded = governing_exclusions([loc for _r, loc in needed], keys, db, variables=[variable])
    saved_at = pq.saved_at_batch(duck, [row[0] for row, _loc in needed])
    kept = {
        row[0]: _Saved(row[0], row[3], row[4], row[2], str(saved_at.get(row[0]) or ""), loc)
        for (row, loc), out in zip(needed, excluded, strict=True) if out is None
    }

    found: list[MixedSave] = []
    told: list[set] = []
    # Widest place first: a saved location inside a place already told is the same mix.
    for place in sorted(crowded, key=lambda p: (len(p), [str(v) for _k, v in p])):
        here = [kept[row[0]] for row, _loc in crowded[place] if row[0] in kept]
        m = _judge(variable, dict(place), here)
        ids = {s.record_id for s in here}
        if m is not None and not any(ids <= t for t in told):
            found.append(m)
            told.append(ids)
    if found:
        Log.info(
            f"[mixed] {variable}: {len(found)} mixed place(s), "
            f"{sum(len(m.leftover_ids) for m in found)} record(s) not from the newest save, "
            f"in {(time.perf_counter() - t0) * 1000:.1f} ms; first: {found[0].text()}"
        )
    return found


def _judge(variable: str, place: dict, here: list[_Saved]) -> MixedSave | None:
    newest: dict[tuple, str] = {}
    for s in here:
        newest[s.fn, s.variant] = max(newest.get((s.fn, s.variant), ""), s.at)
    old = [s for s in here if s.at < newest[s.fn, s.variant]]
    fns = sorted({s.fn for s in here}, key=lambda f: max(s.at for s in here if s.fn == f), reverse=True)
    if len(fns) < 2 and not old:
        return None

    def below(some: list[_Saved]) -> list[dict]:
        return [{k: v for k, v in s.location.items() if k not in place} for s in some]

    old_ids = {s.record_id for s in old}
    return MixedSave(
        variable=variable,
        location=place,
        saved={f: below([s for s in here if s.fn == f]) for f in fns},
        leftover={f: below([s for s in old if s.fn == f]) for f in fns},
        leftover_ids=tuple(sorted(
            s.record_id for s in here if s.fn != fns[0] or s.record_id in old_ids
        )),
        invocation_ids=frozenset(s.invocation_id for s in here),
    )


def _with_values(fn: str, locs: list[dict]) -> str:
    values = _values(locs)
    return f"{fn} ({values})" if values else fn


def _values(locs: list[dict]) -> str:
    """``cycle 1-3, 5`` for the deepest key; "" at the place itself."""
    key = next((list(loc)[-1] for loc in locs if loc), None)
    if key is None:
        return ""
    values = {str(loc[key]) for loc in locs if key in loc}
    numbers = sorted(int(v) for v in values if v.isdigit())
    if len(numbers) != len(values):
        shown = sorted(values)
        return f"{key} " + ", ".join(shown[:5]) + (", …" if len(shown) > 5 else "")
    runs: list[list[int]] = []
    for n in numbers:
        if runs and n == runs[-1][-1] + 1:
            runs[-1][-1] = n
        else:
            runs.append([n, n])
    return f"{key} " + ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in runs)
