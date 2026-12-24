"""What one run did at each combination: exactly one outcome each.

"The Diff" of the GUI's step view (.claude/plan-the-diff.md). This module is
the ONE owner of the outcomes: their order, words, glyphs and meanings, and
the rule that gives a combination its outcome. Read from the database after
the run, from queries only:

* the run's calls and the records they saved (the provenance graph, handed in
  by ``run_report``): new result, same result, worked but look;
* ``_run_outcome`` rows naming the run (``scidb.provenance.outcomes``):
  failures by who can fix them, not saved, up to date, missing data, excluded,
  not reached;
* ``_run_summary``: the counts, which decide when the two disagree.

It is history: nothing here is read by a step's status, and nothing here says
how a location stands today (``scidb.provenance.status`` does).

**Counts are combinations**, so two variants at one location count twice. The
outcomes of what the run started add up to ``RunSummary.total``; Missing data
found before the loop, and Excluded, never started and come on top.
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING

from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.provenance.run_summary import RunSummary
    from scidb.store.database import DatabaseManager

NEW_RESULT = "new_result"
SAME_RESULT = "same_result"
LOOK = "look"
UP_TO_DATE = "up_to_date"
MISSING_DATA = "missing_data"
EXCLUDED = "excluded"
NOT_REACHED = "not_reached"
NOT_IN_RUN = "not_in_run"
USER_CODE = "user_code"
USER_VALUE = "user_value"
SETUP = "setup"
NOT_SAVED = "not_saved"
INTERNAL = "internal"

WORKED = "Worked"
DID_NOT_RUN = "Didn't run"
WENT_WRONG = "Went wrong"


@dataclass(frozen=True)
class Kind:
    """One outcome. ``tone`` is its colour family (ok, info, neutral, warn,
    bad, internal); the GUI picks the colour."""

    outcome: str
    group: str
    label: str
    glyph: str
    tone: str
    meaning: str


#: Every outcome, in THE order the tiles stand in.
KINDS = (
    Kind(NEW_RESULT, WORKED, "New result", "✓", "ok", "Ran, and saved a result that was not there before."),
    Kind(SAME_RESULT, WORKED, "Same result", "=", "ok", "Ran, and saved exactly what was already there."),
    Kind(LOOK, WORKED, "Worked, but look", "!", "warn",
         "Saved a result that looks odd: empty, NaN, another shape than its neighbours, or an outlier."),
    Kind(UP_TO_DATE, DID_NOT_RUN, "Up to date", "↷", "info",
         "Not run: nothing it depends on had changed since its result was saved."),
    Kind(MISSING_DATA, DID_NOT_RUN, "Missing data", "↓", "warn", "An input has no data here."),
    Kind(EXCLUDED, DID_NOT_RUN, "Excluded", "⊘", "neutral", "Not run: you excluded it."),
    Kind(NOT_REACHED, DID_NOT_RUN, "Not reached", "…", "warn",
         "The run was cancelled, or stopped at its first error, before it got here."),
    Kind(NOT_IN_RUN, DID_NOT_RUN, "Not in this run", "·", "neutral", "The run was not asked to cover this location."),
    Kind(USER_CODE, WENT_WRONG, "Your code", "✕", "bad", "Your function raised an error."),
    Kind(USER_VALUE, WENT_WRONG, "Returned value", "✕", "bad",
         "SciStack could not use the value your function returned."),
    Kind(SETUP, WENT_WRONG, "Setup", "✕", "bad", "A problem with the setup or the data, not with a line of code."),
    Kind(NOT_SAVED, WENT_WRONG, "Not saved", "✕", "bad", "Computed, but no result was saved."),
    Kind(INTERNAL, WENT_WRONG, "SciStack error", "✕", "internal",
         "A bug in SciStack, not in your code, or an error it could not classify."),
)
_BY_OUTCOME = {k.outcome: k for k in KINDS}

#: Least to most worth seeing: what a location shows when it has several.
_RANK = {o: i for i, o in enumerate((
    NOT_IN_RUN, EXCLUDED, UP_TO_DATE, SAME_RESULT, NEW_RESULT, NOT_REACHED, MISSING_DATA, LOOK,
    SETUP, USER_VALUE, USER_CODE, NOT_SAVED, INTERNAL,
))}


def run_outcomes(db: "DatabaseManager", summary: "RunSummary", graph) -> dict:
    """``{tiles, column, locations}`` of one run. *graph* is
    ``run_report``'s reading of the run's calls.

    ``tiles``: every :data:`KINDS` entry with its ``count`` (``None`` for "not
    in this run", which only a table of locations can count) and ``recorded``
    (False: 0 means "unknown", because the run is from before what it left out
    was stored. A count above 0 is always known: the tiles must add up to the
    run's own total).
    ``column``: the outcome per location in the shape of a data view column
    (``scidb.provenance.data_view``), at the keys the step ran per.
    """
    from scidb.provenance import outcomes as stored
    from scidb.provenance.data_view import location_key
    from scidb.provenance.findings import findings_of_run
    from scidb.provenance.query import iteration_levels_batch

    t0 = time.perf_counter()
    schema_keys = list(db.dataset_schema_keys)
    recorded = bool(summary.notes.get("left_out_recorded"))
    levels = iteration_levels_batch(db._duck, list(graph.outputs))
    level = summary.notes.get("level")
    if level is None and levels:
        level = sorted(next(iter(levels.values())), key=schema_keys.index)

    def at(location: dict) -> dict:
        keys = schema_keys if level is None else level
        return {k: location[k] for k in schema_keys if k in keys and location.get(k) is not None}

    found: dict[tuple, list[tuple[str, str]]] = {}
    places: dict[tuple, dict] = {}

    def add(outcome: str, location: dict, text: str = "") -> None:
        place = at(location)
        key = tuple(sorted(place.items()))
        places[key] = place
        found.setdefault(key, []).append((outcome, text))

    odd: dict[str, list[str]] = {}
    for f in findings_of_run(db, summary.run_id):
        odd.setdefault(f["record_id"], []).append(f["text"])
    rows = _stored_rows(db, summary, schema_keys)

    # A result the save dropped. The other outputs of the same call may have
    # been saved: that call is in the graph too, and counts once, as not saved.
    dropped: dict[tuple, list[str]] = {}
    per_place: Counter = Counter()
    for outcome, _blame, reason, location, variables in rows:
        if outcome == stored.NOT_SAVED:
            name = ", ".join(variables)
            dropped.setdefault(tuple(sorted(at(location).items())), []).append(f"{name}: {reason}")
            per_place[(tuple(sorted(location.items())), name)] += 1
    n_dropped: dict[tuple, int] = {}
    for (location, _name), n in per_place.items():
        key = tuple(sorted(at(dict(location)).items()))
        n_dropped[key] = max(n_dropped.get(key, 0), n)

    expected = set(summary.output_types)
    # Per call AND place: a step that reads files is one call for all of them.
    calls: dict[tuple, list[tuple[str, str]]] = {}
    for inv, saved in graph.outputs.items():
        for out_type, rid in saved:
            place = tuple(sorted(at(graph.locations.get(rid, {})).items()))
            calls.setdefault((inv, place), []).append((out_type, rid))
    for (_inv, key), outs in calls.items():
        rids = [rid for _type, rid in outs]
        location = dict(key)
        texts = [t for rid in rids for t in odd.get(rid, ())]
        if n_dropped.get(key) and expected - {t for t, _rid in outs}:
            n_dropped[key] -= 1
            add(NOT_SAVED, location, "; ".join(dict.fromkeys(dropped[key])))
        elif texts:
            add(LOOK, location, "; ".join(dict.fromkeys(texts)))
        elif all(graph.save_counts.get(rid, 1) > 1 for rid in rids):
            add(SAME_RESULT, location)
        else:
            add(NEW_RESULT, location)
    for key, n in n_dropped.items():
        for _ in range(n):
            add(NOT_SAVED, dict(key), "; ".join(dict.fromkeys(dropped[key])))

    left_out_rows: dict[tuple, list[str]] = {}
    for outcome, blame, reason, location, _variables in rows:
        if outcome == stored.FAILED:
            add(blame if blame in _BY_OUTCOME else INTERNAL, location, reason)
        elif outcome == stored.UP_TO_DATE:
            add(UP_TO_DATE, location)
        elif outcome == stored.NO_DATA:
            add(MISSING_DATA, location, "No input data here.")
        elif outcome == stored.MISSING_INPUT:
            add(MISSING_DATA, location, reason)
        elif outcome == stored.EXCLUDED:
            add(EXCLUDED, location, reason)
        elif outcome == stored.NOT_REACHED:
            add(NOT_REACHED, location, reason)
        elif outcome == stored.EXCLUDED_ROW:
            where = ", ".join(f"{k}={v}" for k, v in location.items() if k not in at(location))
            left_out_rows.setdefault(tuple(sorted(at(location).items())), []).append(f"{where}: {reason}")

    counts = Counter(outcome for entries in found.values() for outcome, _text in entries)
    _reconcile(summary, counts, sum(1 for r in rows if r[0] == stored.MISSING_INPUT))

    keys = [k for k in schema_keys if any(k in p for p in places.values())]
    cells = {
        location_key(places[key], keys): _cell(entries, left_out_rows.get(key, []))
        for key, entries in found.items()
    }
    out = {
        "tiles": [
            {
                "outcome": k.outcome, "group": k.group, "label": k.label, "glyph": k.glyph,
                "tone": k.tone, "meaning": k.meaning,
                "count": None if k.outcome == NOT_IN_RUN else counts[k.outcome],
                # Up to date is always in the run's own counts.
                "recorded": recorded or counts[k.outcome] > 0 or k.outcome not in (MISSING_DATA, EXCLUDED),
            }
            for k in KINDS
        ],
        "column": {"variable": "This run", "keys": keys, "resolved": True, "cells": cells},
        "locations": sorted(cells),
    }
    Log.info(
        f"[run_outcomes] run={summary.run_id} fn={summary.function_name}: "
        + (" ".join(f"{k.outcome}={counts[k.outcome]}" for k in KINDS if counts[k.outcome]) or "nothing")
        + f" total={summary.total}{'' if recorded else ' (left-out combinations not recorded)'}"
        f" in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return out


def _cell(entries: list[tuple[str, str]], left_out: list[str]) -> dict:
    """The worst outcome of one location; its hover text names them all."""
    worst = max((o for o, _t in entries), key=_RANK.__getitem__)
    kind = _BY_OUTCOME[worst]
    lines = []
    for (outcome, text), n in Counter(entries).items():
        times = f" ×{n}" if n > 1 else ""
        lines.append((-_RANK[outcome], _BY_OUTCOME[outcome].label + times + (f": {text}" if text else "")))
    detail = [line for _r, line in sorted(lines)]
    note = f"{len(left_out)} excluded" if left_out else ""
    if left_out:
        detail.append(f"Ran without {len(left_out)} excluded: " + "; ".join(left_out[:10]))
    return {
        "state": worst, "glyph": kind.glyph, "label": kind.label, "tone": kind.tone,
        "detail": "\n".join(detail), "note": note, "rank": _RANK[worst], "record_ids": [],
        "outcomes": sorted({o for o, _t in entries}, key=_RANK.__getitem__, reverse=True),
    }


def _stored_rows(db, summary: "RunSummary", schema_keys: list[str]) -> list[tuple]:
    """``(outcome, blame, reason, location, output types)`` of the run's
    ``_run_outcome`` rows, findings left out."""
    from scidb.provenance.outcomes import FINDING, TABLE

    if not db._duck.table_exists(TABLE):
        return []
    key_cols = "".join(f'"{k}", ' for k in schema_keys)
    n = len(schema_keys)
    return [
        (row[n], row[n + 1], row[n + 2] or "",
         {k: str(v) for k, v in zip(schema_keys, row[:n]) if v is not None}, list(row[n + 3] or ()))
        for row in db._duck.fetchall(
            f"SELECT {key_cols}outcome, blame, reason, output_types FROM {TABLE} "
            f"WHERE run_id = ? AND outcome <> '{FINDING}' ORDER BY rowid",
            [summary.run_id],
        )
    ]


def _reconcile(summary: "RunSummary", counts: Counter, never_started: int) -> None:
    """Bring *counts* in line with the run's own. What the run counted and no
    row places (a step that runs once over everything has no location; a draft
    saves nothing) is still counted, under what the summary knows of it."""
    failures = (USER_CODE, USER_VALUE, SETUP, INTERNAL)
    placed = sum(counts[o] for o in failures)
    by_blame = Counter()
    for g in summary.notes.get("failures") or []:
        if not g.get("no_data"):
            by_blame[g.get("blame") if g.get("blame") in failures else INTERNAL] += int(g.get("count") or 0)
    for outcome, n in by_blame.items():
        extra = min(max(n - counts[outcome], 0), max(summary.failed - placed, 0))
        counts[outcome] += extra
        placed += extra
    counts[INTERNAL] += max(summary.failed - placed, 0)
    computed = sum(counts[o] for o in (NEW_RESULT, SAME_RESULT, LOOK, NOT_SAVED))
    counts[NOT_SAVED] += max(summary.computed - computed, 0)
    counts[UP_TO_DATE] = max(counts[UP_TO_DATE], summary.up_to_date)
    counts[MISSING_DATA] = max(counts[MISSING_DATA], summary.no_data + never_started)
    started = sum(counts.values()) - counts[EXCLUDED] - never_started
    if summary.total > started:
        counts[NOT_REACHED] += summary.total - started
    elif started > summary.total:
        Log.warn(
            f"[run_outcomes] run={summary.run_id} fn={summary.function_name}: the outcomes add up to "
            f"{started} started combination(s), the run counted {summary.total}: {dict(counts)}"
        )
