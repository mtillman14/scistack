"""Which combinations one run covers, so its outcomes can add up to them.

The rule for *expected* is the status's (``status.run_locations``: planning,
crossed and ragged keys), narrowed to what the run was asked for. A run that
reads files also covers every location it found a file for. An expected
combination is then excluded, ran, or is missing an input
(``foreach_prepare._leave_out_missing_inputs``); what a run that ended early
never got to is the rest (``run_summary.RunRecorder``).

Called by the run's preparation once its keys are settled, and by the recorder
for a run that failed before that point.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Callable

from scidb.model.log import Log
from scidb.provenance.outcomes import EXCLUDED
from scidb.store.schema_values import schema_str
from scidb.store.unrecorded import location_text

if TYPE_CHECKING:
    from scidb.provenance.narrowing import Narrowing
    from scidb.provenance.run_summary import RunSummary
    from scidb.store.database import DatabaseManager


def place_of(combo: dict, level) -> tuple:
    """One combination's place at *level*, for comparing."""
    return tuple(location_text(combo.get(k)) for k in level)


def _asked_for(wanted: "dict[str, list[str]]", locations) -> "Callable[[dict], bool]":
    """Whether a run narrowed to *wanted* values and *locations* covers a place."""
    from scifor.locations import LocationFilter

    values = {k: set(vals) for k, vals in wanted.items()}
    chosen = LocationFilter.of(locations)
    return lambda loc: all(location_text(loc.get(k)) in vals for k, vals in values.items()) and chosen.matches(loc)


def not_in_run(db: "DatabaseManager", summary: "RunSummary", covered: "set[tuple]") -> dict[str, int]:
    """The combinations expected NOW that the run did not cover:
    ``{not_selected, added_since}``. *covered*: its places (:func:`place_of`)."""
    from scidb.provenance.status import run_locations

    level = summary.notes["level"]
    planned = run_locations(
        db, level, outputs=list(summary.output_types),
        inputs=list(dict.fromkeys((summary.settings.get("input_types") or {}).values())),
    )
    asked_for = _asked_for(summary.notes.get("wanted") or {}, summary.settings.get("locations"))
    before = {tuple(p) for p in (summary.notes.get("left_out_before") or {}).get("places") or ()}
    counts = {"not_selected": 0, "added_since": 0}
    for loc in planned:
        place = place_of(loc, level)
        if place not in covered:
            counts["added_since" if asked_for(loc) and place not in before else "not_selected"] += 1
    return counts


def cover(
    narrowing: "Narrowing",
    db: "DatabaseManager | None",
    level: list[str],
    *,
    fn_name: str,
    explicit: "dict[str, list]",
    locations,
    outputs: list[str],
    inputs: list[str],
    found: "list[dict] | None" = None,
) -> None:
    """Set ``narrowing.expected`` and note the excluded ones, with why.

    *explicit*: the values the call or the tab's scope gave a key; *found*: the
    combinations with a file on disk. Leaves ``expected`` None (the run's
    report then says "not recorded") when there is no database or the
    locations are too many to plan."""
    from scidb.provenance.status import run_locations
    from scidb.store.exclusions import governing_exclusions

    if db is None:
        return
    order = list(db.dataset_schema_keys)
    level = [k for k in order if k in level]
    found = [{k: c[k] for k in level if c.get(k) is not None} for c in found or []]
    try:
        planned = run_locations(db, level, outputs=outputs, inputs=inputs, files=found)
    except ValueError as e:
        Log.warn(f"[coverage] {fn_name}: the expected combinations are not known: {e}")
        return
    wanted = {k: sorted({schema_str(v) for v in vals}) for k, vals in explicit.items() if k in level}
    asked_for = _asked_for(wanted, locations)
    seen: dict[tuple, dict] = {}
    for loc in [*planned, *found]:
        if asked_for(loc):
            seen.setdefault(place_of(loc, level), loc)
    narrowing.level = level
    narrowing.wanted = wanted
    narrowing.expected = list(seen.values())
    n_excluded = 0
    for loc, why in zip(
        narrowing.expected,
        governing_exclusions(narrowing.expected, order, db, outputs=outputs, inputs=inputs),
        strict=True,
    ):
        if why is not None:
            narrowing.leave_out(EXCLUDED, loc, why.reason)
            n_excluded += 1
    Log.info(
        f"[coverage] {fn_name}: {len(narrowing.expected)} combination(s) expected at "
        f"{'/'.join(level) or 'the whole dataset'} (planned {len(planned)}, files found {len(found)}, "
        f"given values for {sorted(wanted) or 'no key'}), {n_excluded} excluded"
    )


def note_all_excluded(
    narrowing: "Narrowing", db: "DatabaseManager | None", rows: list[dict],
    *, fn_name: str, outputs: list[str], inputs: list[str],
) -> None:
    """Note each combination whose every finer location (a subject's trials) is
    excluded, for a run that combines them: if it then finds no data, that is
    because it was excluded, not because data is missing. One finer location
    expected and not excluded, saved or not, and it is not noted.
    *rows*: the finer locations left out of the loaded data."""
    from scidb.provenance.status import run_locations
    from scidb.store.exclusions import governing_exclusions

    if db is None or not rows:
        return
    level = narrowing.level
    order = list(db.dataset_schema_keys)
    keys = [k for k in order if k in level or any(r.get(k) is not None for r in rows)]
    under: dict[tuple, list[dict]] = {place_of(r, level): [] for r in rows}
    try:
        finer = run_locations(db, keys, outputs=[], inputs=inputs)
    except ValueError as e:
        Log.warn(f"[coverage] {fn_name}: the finer locations are not known: {e}")
        return
    finer = [f for f in finer if place_of(f, level) in under]
    why = governing_exclusions(finer, order, db, outputs=outputs, inputs=inputs)
    for loc, excluded in zip(finer, why, strict=True):
        under[place_of(loc, level)].append(excluded)
    for place, found in under.items():
        if found and all(found):
            at = {k: v for k, v in zip(level, place, strict=True) if v}
            narrowing.all_excluded.append({"location": at, "count": len(found)})
    if narrowing.all_excluded:
        Log.info(f"[coverage] {fn_name}: everything is excluded at {narrowing.all_excluded[:5]}")
