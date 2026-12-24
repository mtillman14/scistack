"""What one run did at each combination: exactly one tile each, adding up to
the combinations the run covered.

"The Diff" of the GUI's step view (.claude/plan-diff-tiles.md). This module is
the ONE owner of the tiles: their order, words, glyphs and meanings, their
parts, the rule that puts a combination in one, each row's text, and the
total. The GUI only shows them. Read from the database after the run, from:

* the run's calls and the records they saved (handed in by ``run_report``),
  compared with what the step had saved there before the run started
  (``query.earlier_results``);
* ``_run_outcome`` rows naming the run (``scidb.provenance.outcomes``): what
  failed, was left out, or was never reached;
* ``_run_summary``: the run's own counts and how many combinations it was
  expected to cover (``scidb.provenance.run_coverage``), which the tiles are
  checked against. A combination neither places is reported, never dropped.

It is history: nothing here is read by a step's status, and nothing here says
how a location stands today (``scidb.provenance.status`` does).

A step that ran several times at one combination (once per value of a
Parameter) has one entry per time, and the total says so.
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING

from scidb.model.log import Log
from scidb.provenance import outcomes as stored
from scidb.provenance.outcomes import ERROR_LABELS

if TYPE_CHECKING:
    from scidb.provenance.run_summary import RunSummary
    from scidb.store.database import DatabaseManager

EXCLUDED = "excluded"
MISSING_DATA = "missing_data"
ENDED_EARLY = "ended_early"
ERROR = "error"
NOT_KEPT = "not_kept"
NEW = "new"
MATCHES = "matches"
CHANGED_INPUTS = "changed_inputs"
CHANGED_CODE = "changed_code"
CHANGED_BOTH = "changed_both"

SKIPPED = "skipped"
SAME = "same"
DIFFER = "differ"

_VALUES = ((DIFFER, "values differ"), (SAME, "values same"))


@dataclass(frozen=True)
class Tile:
    """One tile. ``tone`` is its colour family (ok, info, neutral, warn, bad);
    the GUI picks the colour. ``parts``: ``(part, label)`` in order."""

    tile: str
    label: str
    glyph: str
    tone: str
    meaning: str
    parts: tuple[tuple[str, str], ...] = ()


#: Every tile, in THE order they stand in.
TILES = (
    Tile(NEW, "New schema key combos", "✓", "ok",
         "First time this step saved a result at this schema key combination."),
    Tile(MATCHES, "Matches existing", "=", "neutral",
         "There already was a result from the same inputs and code.",
         ((SKIPPED, "skipped"), (SAME, "reran, values same"), (DIFFER, "⚠ reran, values differ"))),
    Tile(CHANGED_INPUTS, "Changed inputs", "↻", "info",
         "There was a result already, made from other inputs: data, parameters, filters or run settings.", _VALUES),
    Tile(CHANGED_CODE, "Changed code", "↻", "info",
         "There was a result already, made by an earlier version of this function.", _VALUES),
    Tile(CHANGED_BOTH, "Changed inputs and code", "↻", "info",
         "There was a result already, made from other inputs by an earlier version of this function.", _VALUES),
    Tile(ERROR, "Error", "✕", "bad", "The run tried, but no result was saved.", tuple(ERROR_LABELS.items())),
    Tile(MISSING_DATA, "Missing data", "↓", "warn", "An input has nothing to give here."),
    Tile(EXCLUDED, "Excluded", "⊘", "neutral",
         "You excluded it: everywhere, for this output, or for an earlier variable."),
    Tile(ENDED_EARLY, "Run ended early", "…", "warn",
         "The run was cancelled, stopped at an error, or crashed before it got here."),
    Tile(NOT_KEPT, "Ran without saving", "·", "neutral",
         "It ran, and was never going to save: a draft run, or a step with no output."),
)
#: Shown only when it has something: no ordinary run does.
_ONLY_WHEN_USED = (NOT_KEPT,)
#: Not shown at 0: "⚠ 0" would read as a warning.
_PART_ONLY_WHEN_USED = ((MATCHES, DIFFER),)
_BY_TILE = {t.tile: t for t in TILES}

#: The first that fits wins, for one call with several outputs and for one
#: location with several calls.
_FIRST = {t: i for i, t in enumerate((
    EXCLUDED, MISSING_DATA, ENDED_EARLY, ERROR, NEW, MATCHES, CHANGED_INPUTS, CHANGED_CODE, CHANGED_BOTH, NOT_KEPT,
))}


@dataclass(frozen=True)
class Entry:
    """One combination's place: a tile, its part ("" when it has none), why."""

    tile: str
    part: str = ""
    text: str = ""

    @property
    def key(self) -> str:
        """What the GUI's switches filter by."""
        return f"{self.tile}/{self.part}" if self.part else self.tile

    @property
    def label(self) -> str:
        t = _BY_TILE[self.tile]
        part = dict(t.parts).get(self.part)
        return f"{t.label} · {part}" if part else t.label


def run_outcomes(db: "DatabaseManager", summary: "RunSummary", graph) -> dict:
    """``{tiles, total, column, locations}`` of one run. *graph* is
    ``run_report``'s reading of the run's calls.

    ``tiles``: ``{tile, label, glyph, tone, meaning, count, recorded, parts}``;
    ``recorded`` is False when 0 means "unknown" (a run from before what it
    left out was stored). ``total``: :func:`_total`.
    ``column``: the tile per location in the shape of a data view column
    (``scidb.provenance.data_view``), at the keys the step ran per; each cell's
    ``outcomes`` are the :attr:`Entry.key` of all its entries.
    """
    from scidb.provenance.data_view import location_key
    from scidb.provenance.query import iteration_levels_batch
    from scidb.provenance.run_coverage import place_of

    t0 = time.perf_counter()
    order = list(db.dataset_schema_keys)
    level = summary.notes.get("level")
    if level is None:
        levels = iteration_levels_batch(db._duck, list(graph.outputs))
        level = next(iter(levels.values()), order)
    level = [k for k in order if k in level]
    #: The run stored what it was expected to cover, so the tiles must add up.
    complete = summary.notes.get("expected") is not None

    entries: dict[tuple, list[Entry]] = {}

    def add(location: dict, entry: Entry) -> None:
        entries.setdefault(place_of(location, level), []).append(entry)

    rows = _stored_rows(db, summary, order)
    left_out_rows: dict[tuple, list[str]] = {}
    all_excluded = {
        place_of(e["location"], level): e["count"] for e in summary.notes.get("all_excluded") or []
    }
    n_never_started = 0
    not_saved: dict[tuple, dict[str, list[str]]] = {}
    for outcome, blame, reason, location, variables in rows:
        place = place_of(location, level)
        if outcome == stored.FAILED:
            add(location, Entry(ERROR, blame if blame in ERROR_LABELS else "internal", reason))
        elif outcome == stored.NOT_SAVED:
            not_saved.setdefault(place, {}).setdefault(", ".join(variables), []).append(reason)
        elif outcome == stored.UP_TO_DATE:
            add(location, Entry(MATCHES, SKIPPED))
        elif outcome == stored.NO_DATA and place in all_excluded:
            n = all_excluded[place]
            what = "the 1 result" if n == 1 else f"all {n} results"
            add(location, Entry(EXCLUDED, "", f"{what} it would use here {'is' if n == 1 else 'are'} excluded"))
        elif outcome == stored.NO_DATA:
            add(location, Entry(MISSING_DATA, "", reason or "No input data here."))
        elif outcome == stored.MISSING_INPUT:
            n_never_started += 1
            add(location, Entry(MISSING_DATA, "", reason))
        elif outcome == stored.EXCLUDED:
            n_never_started += 1
            add(location, Entry(EXCLUDED, "", reason))
        elif outcome == stored.NOT_REACHED:
            add(location, Entry(ENDED_EARLY))
        elif outcome == stored.NOT_KEPT:
            add(location, Entry(NOT_KEPT, "", reason))
        elif outcome == stored.EXCLUDED_ROW:
            where = ", ".join(f"{k}={v}" for k, v in location.items() if k not in level)
            left_out_rows.setdefault(place, []).append(f"{where}: {reason}")

    for place, entry in _saved(db, summary, graph, level, not_saved):
        entries.setdefault(place, []).append(entry)

    if not complete:
        _fill_from_counts(summary, entries, n_never_started)
    counts = Counter((e.tile, e.part) for es in entries.values() for e in es)
    total = _total(db, summary, graph, entries, level, n_never_started, complete)

    placed = {p: es for p, es in entries.items() if any(p)}
    keys = [k for i, k in enumerate(level) if any(p[i] for p in placed)]
    cells = {
        location_key({k: v for k, v in zip(level, place, strict=True) if v}, keys):
            _cell(es, left_out_rows.get(place, []))
        for place, es in placed.items()
    }
    out = {
        "tiles": _tiles(counts, bool(summary.notes.get("left_out_recorded"))),
        "total": total,
        "column": {"variable": "This run", "keys": keys, "resolved": True, "cells": cells},
        "locations": sorted(cells),
    }
    Log.info(
        f"[run_outcomes] run={summary.run_id} fn={summary.function_name}: "
        + (" ".join(f"{t}{'/' + p if p else ''}={n}" for (t, p), n in counts.items()) or "nothing")
        + f"; {total['text']} in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return out


def _tiles(counts: Counter, recorded: bool) -> list[dict]:
    out = []
    for t in TILES:
        n = sum(c for (tile, _part), c in counts.items() if tile == t.tile)
        if not n and t.tile in _ONLY_WHEN_USED:
            continue
        out.append({
            "tile": t.tile, "label": t.label, "glyph": t.glyph, "tone": t.tone, "meaning": t.meaning,
            "count": n,
            "recorded": recorded or n > 0 or t.tile not in (MISSING_DATA, EXCLUDED),
            "parts": [
                {"part": part, "label": label, "count": counts[(t.tile, part)]}
                for part, label in t.parts
                if counts[(t.tile, part)] or (t.tile, part) not in _PART_ONLY_WHEN_USED
            ],
        })
    return out


# ---------------------------------------------------------------------------
# What was saved
# ---------------------------------------------------------------------------


def _saved(db, summary, graph, level: list[str], not_saved: dict):
    """``(place, entry)`` per call that computed a value. A call that read
    files covers every file, so it is one entry per place."""
    from scidb.provenance.query import earlier_results, input_changes
    from scidb.provenance.run_coverage import place_of
    from scidb.provenance.run_summary import run_local_start

    # Results the save dropped. The other outputs of the same call may have
    # been saved: that call is in the graph too, and is one entry, an error.
    texts = {
        place: "; ".join(dict.fromkeys(f"{v}: {r}" if v else r for v, rs in by_var.items() for r in rs))
        for place, by_var in not_saved.items()
    }
    dropped = {place: max(len(rs) for rs in by_var.values()) for place, by_var in not_saved.items()}

    expected = set(summary.output_types)
    calls: dict[tuple, list[tuple[str, str]]] = {}
    for inv, saved in graph.outputs.items():
        for out_type, rid in saved:
            calls.setdefault((inv, place_of(graph.locations.get(rid, {}), level)), []).append((out_type, rid))
    start = run_local_start(summary)
    earlier = {} if start is None else earlier_results(
        db._duck, summary.function_name,
        [(inv, rid) for (inv, _p), outs in calls.items() for _t, rid in outs], start.isoformat(), level,
    )
    changes = input_changes(db._duck, [
        (inv, was["invocation_id"]) for (inv, _p), found in earlier.items() for was in found
        if not (was["same_inputs"] and was["same_options"])
    ])
    for (inv, place), outs in calls.items():
        types = {t for t, _rid in outs}
        if dropped.get(place) and expected - types:
            dropped[place] -= 1
            yield place, Entry(ERROR, "user_value", texts[place])
        else:
            yield place, _compared(inv, types, earlier.get((inv, place), []), changes)
    for place, n in dropped.items():
        for _ in range(n):
            yield place, Entry(ERROR, "user_value", texts[place])


def _compared(inv: str, types: set, found: list[dict], changes: dict) -> Entry:
    """One call against what was there: *found* has an entry per output that
    had a result. An output with none makes the call new."""
    if types - {f["type"] for f in found}:
        return Entry(NEW)
    part = SAME if all(f["same_values"] for f in found) else DIFFER
    tiles = {
        (CHANGED_BOTH if not f["same_code"] else CHANGED_INPUTS)
        if not (f["same_inputs"] and f["same_options"])
        else (MATCHES if f["same_code"] else CHANGED_CODE): f
        for f in found
    }
    tile = min(tiles, key=_FIRST.__getitem__)
    if tile == MATCHES:
        text = "" if part == SAME else (
            "The same inputs and code gave another value: something random, or a file it reads, changed."
        )
        return Entry(tile, part, text)
    if tile == CHANGED_CODE:
        return Entry(tile, part)
    return Entry(tile, part, "; ".join(changes[(inv, tiles[tile]["invocation_id"])]))


# ---------------------------------------------------------------------------
# The total
# ---------------------------------------------------------------------------


def _total(db, summary, graph, entries: dict, level: list[str], n_never_started: int, complete: bool) -> dict:
    """``{count, combos, repeats, unaccounted, text, others}``: what the tiles
    add up to, in words. ``count`` is None for a run that did not store what it
    was expected to cover. ``others``: the expected combinations that were not
    part of the run, outside the total ("" when there are none)."""
    n = sum(len(es) for es in entries.values())
    if not complete:
        return {
            "count": None, "combos": None, "repeats": 0, "unaccounted": 0, "others": "",
            "text": "Total: not recorded for this run",
        }
    from scidb.provenance.query import any_output_deleted

    # Two independent checks: every expected place has an entry, and as many
    # combinations started as the run counted.
    unaccounted = max(summary.notes["expected"] - len(entries), summary.total - (n - n_never_started), 0)
    deleted = unaccounted > 0 and any_output_deleted(db._duck, graph.all_invocation_ids)
    if unaccounted and not deleted:
        Log.error(
            f"[run_outcomes] run={summary.run_id} fn={summary.function_name}: {unaccounted} combination(s) "
            f"unaccounted for: expected {summary.notes['expected']} places, the run counted {summary.total} "
            f"started; placed {len(entries)} places, {n - n_never_started} started: "
            f"{dict(Counter(e.key for es in entries.values() for e in es))}"
        )
    combos, repeats = len(entries), n - len(entries)
    text = f"Total: {_combos(combos)}"
    if repeats:
        text = f"Total: {_combos(combos)} + {_n(repeats, 'repeat')} = {n}: {_why_repeated(db, graph, entries)}"
    if unaccounted:
        text += f" · {_combos(unaccounted)} " + ("whose results were deleted since" if deleted else "unaccounted for")
    return {
        "count": n, "combos": combos, "repeats": repeats, "unaccounted": unaccounted, "text": text,
        "others": _others(db, summary, set(entries)),
    }


def _n(n: int, noun: str) -> str:
    return f"{n} {noun}{'' if n == 1 else 's'}"


def _combos(n: int) -> str:
    return _n(n, "combo")


def _why_repeated(db, graph, entries: dict) -> str:
    """``12 combos ran once per value of `cutoff` (20, 30)``: the settings of
    earlier steps in which the versions of one input at one place differ. (Two
    values of this step's OWN Parameter are two runs.)"""
    from scidb.provenance.query import input_versions

    times = _combos(sum(1 for es in entries.values() if len(es) > 1))
    by = [
        f"`{setting.rsplit('.', 1)[-1]}` ({', '.join(vals[:6])}{', …' if len(vals) > 6 else ''})"
        for setting, vals in input_versions(db._duck, graph.all_invocation_ids).items()
    ]
    if by:
        return f"{times} ran once per value of {' and '.join(by)}"
    return f"{times} ran once per version of an input"


def _others(db, summary, covered: set) -> str:
    from scidb.provenance.run_coverage import not_in_run

    try:
        counts = not_in_run(db, summary, covered)
    except ValueError as e:  # too many locations to plan
        Log.warn(f"[run_outcomes] run={summary.run_id}: the other combinations are not known: {e}")
        return ""
    n = sum(counts.values())
    if not n:
        return ""
    why = [f"{counts[k]} {words}" for k, words in (("not_selected", "not selected"), ("added_since", "added since")) if counts[k]]
    return f"{n} other{' wasn' if n == 1 else 's weren'}'t part of this run: {', '.join(why)}"


def _fill_from_counts(summary: "RunSummary", entries: dict, n_never_started: int) -> None:
    """A run from before the expected combinations were stored: what it
    counted and no row places is added from its summary, at no location."""
    have = Counter(e.tile for es in entries.values() for e in es)
    nowhere: list[Entry] = []
    failed = summary.failed - have[ERROR]
    for g in summary.notes.get("failures") or []:
        if not g.get("no_data") and failed > 0:
            blame = g.get("blame") if g.get("blame") in ERROR_LABELS else "internal"
            n = min(int(g.get("count") or 0), failed)
            nowhere += [Entry(ERROR, blame, g.get("reason") or "")] * n
            failed -= n
    nowhere += [Entry(ERROR, "internal")] * max(failed, 0)
    skipped = sum(1 for es in entries.values() for e in es if e.part == SKIPPED)
    nowhere += [Entry(MATCHES, SKIPPED)] * max(summary.up_to_date - skipped, 0)
    nowhere += [Entry(MISSING_DATA, "", "No input data here.")] * max(
        summary.no_data - (have[MISSING_DATA] - min(n_never_started, have[MISSING_DATA])), 0
    )
    if nowhere:
        entries.setdefault((), []).extend(nowhere)


def _cell(entries: list[Entry], left_out: list[str]) -> dict:
    """One location's cell: the first tile that fits; its hover names them all."""
    ranked = sorted(Counter(entries).items(), key=lambda kv: (_FIRST[kv[0].tile], kv[0].part, kv[0].text))
    top = ranked[0][0]
    kind = _BY_TILE[top.tile]
    detail = [
        e.label + (f" ×{n}" if n > 1 else "") + (f": {e.text}" if e.text else "") for e, n in ranked
    ]
    if left_out:
        detail.append(f"Ran without {len(left_out)} excluded: " + "; ".join(left_out[:10]))
    return {
        "state": top.tile, "glyph": kind.glyph, "label": top.label, "tone": kind.tone,
        "text": top.text, "detail": "\n".join(detail),
        "note": f"{len(left_out)} excluded" if left_out else "",
        "rank": len(_FIRST) - _FIRST[top.tile], "record_ids": [],
        "outcomes": list(dict.fromkeys(e.key for e, _n_ in ranked)),
    }


def _stored_rows(db, summary: "RunSummary", schema_keys: list[str]) -> list[tuple]:
    """``(outcome, blame, reason, location, output types)`` of what the run
    stored beside its results, findings left out: its ``_run_outcome`` rows
    and, for a step that runs once over everything, its notes."""
    from scidb.provenance.outcomes import FINDING, TABLE

    whole = [
        (outcome, blame, reason or "", {}, variables) for outcome, blame, reason, variables in summary.notes.get("whole_dataset") or []
    ]
    if not db._duck.table_exists(TABLE):
        return whole
    key_cols = "".join(f'"{k}", ' for k in schema_keys)
    n = len(schema_keys)
    return whole + [
        (row[n], row[n + 1], row[n + 2] or "",
         {k: str(v) for k, v in zip(schema_keys, row[:n]) if v is not None}, list(row[n + 3] or ()))
        for row in db._duck.fetchall(
            f"SELECT {key_cols}outcome, blame, reason, output_types FROM {TABLE} "
            f"WHERE run_id = ? AND outcome <> '{FINDING}' ORDER BY rowid",
            [summary.run_id],
        )
    ]
