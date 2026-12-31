"""Did that step work? Per-location state and the step verdict (GitHub #28).

The one owner of the per-(variable, location) answer and of the step verdict
a scientist reads on every surface: the node chip, the run report header, the
data view and the Activity Bar tree. Companion doc:
``docs/claude/pipeline-status.md``. Plan: ``.claude/plan-pipeline-introspection.md``.

**Planned locations** of a step's output (the denominator, no guessing): the
Cartesian product of the levels of the step's iteration keys, where a key's
levels are every value it has in ``_schema``, taken by each key's role
(``scidb.store.key_roles``: planning groups, crossed, ragged) with
not-recorded locations found, never expected (:func:`planned_locations`,
docs/claude/planning-keys.md). Never derived from the output's
own records (Resolved 5): the keys come from the step's iteration level
(``scidb.run.schema_level.resolve_schema_level``, the owner ``for_each``
uses), the levels live from ``_schema`` on every call. Exclusions that govern
a location (global, scoped to the output, or inherited from an input:
``scidb.store.exclusions.governing_exclusions``) make it ⊘.

Odd results (``scidb.provenance.findings``: all NaN, an outlier, ...) are
computed and stored, and are not part of any state (user, 2026-12-24).

**Location states** (glyphs are shapes, so they read without colour):

====  ==============  ====================================================
✓     present         a record exists, current
↻     outdated        present, but the code changed or an input was re-saved
                      (its own function's code, or any function upstream)
✕     failed          the last run raised here (error text kept)
∅     missing         the step saved below its level (``distribute``) and
                      other data has this saved location, but it does not
↓     missing_input   not computed: an input has no data here
＋    new             inputs present, no output, the step ran before and
                      the inputs arrived since (attention, not a problem)
○     not_run         inputs present, the step has never run here
⊘     excluded        an exclusion governs it
====  ==============  ====================================================

**Step verdict** over the planned locations (scoped to a run's
``locations=`` for a run verdict): ✅ succeeded (every counted location ✓),
otherwise not complete with reasons in a fixed priority (✕ > ∅ > ↓ > ○ > ↻; ∅ missing never asks for a run), plus ⏸ cancelled
/ stopped for a run. ＋ new is never part of the word: it is an attention
note beside it. Every input is a stored fact (records, ``_run_outcome``,
exclusions, ``_schema``), so no surface computes a private version; GUI-only
reasons (an unconnected input edge) are added by the GUI in the same chip.

Everything is batched: a fixed number of queries per output variable and
input variable, never one per location. Each phase is timed
(``[timing] step_status(<fn>)``) so a slow refresh names its phase (Stage 0).
"""

from __future__ import annotations

import itertools
import math
import time
from collections import Counter
from collections.abc import Callable, Collection
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from scidb.model.log import Log
from scidb.provenance.graph import SAVE_FUNCTION_NAME
from scidb.provenance.outcomes import failed_text

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

PRESENT = "present"
OUTDATED = "outdated"
FAILED = "failed"
#: A step that saves below its level (``distribute``) saved at the run
#: location but not at this saved location, which other data has.
MISSING = "missing"
MISSING_INPUT = "missing_input"
NEW = "new"
NOT_RUN = "not_run"
EXCLUDED = "excluded"
STATES = (PRESENT, OUTDATED, FAILED, MISSING, MISSING_INPUT, NEW, NOT_RUN, EXCLUDED)

#: THE glyph of each state.
GLYPHS = {
    PRESENT: "✓",
    OUTDATED: "↻",
    FAILED: "✕",
    MISSING: "∅",
    MISSING_INPUT: "↓",
    NEW: "＋",
    NOT_RUN: "○",
    EXCLUDED: "⊘",
}

#: THE words of each state.
LABELS = {
    PRESENT: "present",
    OUTDATED: "outdated",
    FAILED: "failed",
    MISSING: "missing",
    MISSING_INPUT: "missing input",
    NEW: "new",
    NOT_RUN: "not run",
    EXCLUDED: "excluded",
}

#: THE one-line meaning of each state: the data view's legend (its filter
#: buttons' tooltips). Plain words, what the user can do where it helps.
MEANINGS = {
    PRESENT: "Saved by this step's current code.",
    OUTDATED: "Saved by older code, or from inputs saved again since. Run again to update.",
    FAILED: "The step raised an error here on its last run, or computed a value that could not be saved.",
    MISSING: "Other data has this location, but this step saved nothing here. Exclude it if that is expected.",
    MISSING_INPUT: "An input this step needs is not there.",
    NEW: "Inputs arrived since the step last ran. Run to include.",
    NOT_RUN: "Inputs are there, but the step has not run here yet.",
    EXCLUDED: "Excluded on purpose, for every variable or for this one.",
}

#: Why a location is outdated.
CODE_CHANGED = "code_changed"
INPUTS_CHANGED = "inputs_changed"

#: Merging several outputs at one location: the worst wins. Excluded is
#: lowest so that one output excluded and another failed reads failed.
_SEVERITY = {
    EXCLUDED: 0, PRESENT: 1, NEW: 3, OUTDATED: 4,
    NOT_RUN: 5, MISSING: 6, MISSING_INPUT: 7, FAILED: 8,
}

# The verdict words.
SUCCEEDED = "succeeded"
NOT_COMPLETE = "not_complete"
VERDICT_GLYPHS = {SUCCEEDED: "✅", NOT_COMPLETE: "✕"}
VERDICT_LABELS = {
    SUCCEEDED: "Succeeded",
    NOT_COMPLETE: "Not complete",
}

# Reason kinds, in THE priority order (a run adds cancelled / stopped first).
CANCELLED = "cancelled"
STOPPED = "stopped"
#: Only told (a chip, the status line): never a reason, so not in the order.
NOT_SELECTED = "not_selected"
REASON_ORDER = (CANCELLED, STOPPED, FAILED, MISSING, MISSING_INPUT, NOT_RUN, CODE_CHANGED, INPUTS_CHANGED)
REASON_GLYPHS = {
    CANCELLED: "⏸", STOPPED: "⏸", FAILED: "✕", MISSING: "∅", MISSING_INPUT: "↓", NOT_RUN: "○",
    CODE_CHANGED: "✎", INPUTS_CHANGED: "↑", EXCLUDED: "⊘", NEW: "＋", NOT_SELECTED: "◌",
}

#: Above this many planned locations per output the product is not built.
MAX_PLANNED = 1_000_000


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------


@dataclass
class LocationStatus:
    """One (variable, location): its state and everything that explains it."""

    location: dict[str, str]
    state: str
    #: The sentence a renderer shows beside the glyph.
    detail: str = ""
    record_ids: list[str] = field(default_factory=list)
    #: ``code_changed`` / ``inputs_changed`` for an outdated location.
    outdated_by: str | None = None
    #: What changed upstream since the record here was made, for a location
    #: outdated by it (``scidb.provenance.changed_inputs``).
    changes: tuple = ()
    #: The input with no data here (missing input).
    missing_input: str | None = None
    #: The error text (failed).
    error: str | None = None
    #: What kind of error (failed): ``outcomes.ERROR_LABELS``' key.
    blame: str | None = None
    #: The exclusion (excluded): reason, scope, inherited_from.
    exclusion: dict | None = None

    @property
    def glyph(self) -> str:
        return GLYPHS[self.state]

    def to_dict(self) -> dict:
        return {
            "location": dict(self.location),
            "state": self.state,
            "glyph": self.glyph,
            "label": LABELS[self.state],
            "detail": self.detail,
            "record_ids": list(self.record_ids),
            "outdated_by": self.outdated_by,
            "missing_input": self.missing_input,
            "error": self.error,
            "exclusion": self.exclusion,
        }


@dataclass
class VariableStatus:
    """Every planned location of one output variable of one step."""

    variable: str
    function_name: str | None
    keys: list[str]
    locations: list[LocationStatus] = field(default_factory=list)
    #: False when the step's level could not be resolved: no planned set.
    resolved: bool = True
    notes: list[str] = field(default_factory=list)
    #: Locations whose records were saved outside ``for_each`` (no findings
    #: were checked there): they say "not checked", never ✓-with-no-findings.
    unchecked: int = 0
    #: ``{record_id: location}`` of the records judged here, at every schema
    #: key they carry. A step that saves below its level (``distribute``)
    #: has records deeper than ``keys``; the data view lists them there.
    record_locations: dict[str, dict] = field(default_factory=dict, repr=False)
    #: Where the records are SAVED (:func:`saved_keys`): ``keys``, or deeper
    #: for a step that saves below its level. Then every location the step
    #: saved at is listed per saved location (present, ∅ missing or ⊘).
    saved_keys: list[str] = field(default_factory=list)
    #: ``{record_id: (who saved it, location)}`` of the variable's current
    #: records this step did NOT make: another function's name, or None for a
    #: hand save. :func:`location_status` places them; a verdict never does.
    other_records: dict[str, tuple[str | None, dict]] = field(default_factory=dict, repr=False)
    #: Expected locations the step's own selection leaves out (:func:`_not_selected`),
    #: and those with no input data because an earlier step's does (``left_out``).
    not_selected: list[dict] = field(default_factory=list, repr=False)
    #: Planned locations with nothing to run: an earlier step leaves them out,
    #: or the step's own derived-key filter keeps nothing there.
    nothing_owed: int = 0

    @property
    def counts(self) -> dict[str, int]:
        out = {s: 0 for s in STATES}
        for loc in self.locations:
            out[loc.state] += 1
        return out

    def to_dict(self, limit: int | None = None) -> dict:
        locs = self.locations if limit is None else self.locations[:limit]
        return {
            "variable": self.variable,
            "function_name": self.function_name,
            "keys": list(self.keys),
            "saved_keys": list(self.saved_keys or self.keys),
            "resolved": self.resolved,
            "counts": self.counts,
            "planned": len(self.locations),
            "unchecked": self.unchecked,
            "notes": list(self.notes),
            "locations": [loc.to_dict() for loc in locs],
            "truncated": len(locs) < len(self.locations),
        }


def _plural(key: str) -> str:
    """A schema key's name for more than one of it: subjects, classes, studies."""
    low = key.lower()
    if low.endswith(("s", "x", "z", "ch", "sh")):
        return key + "es"
    if low.endswith("y") and len(low) > 1 and low[-2] not in "aeiou":
        return key[:-1] + "ies"
    return key + "s"


@dataclass
class Reason:
    kind: str
    count: int | None
    #: Up to a few locations, for "where?" (the data view filters on them).
    locations: list[dict] = field(default_factory=list)
    #: ``{blame: locations}`` of a FAILED reason, so its text names the error.
    blames: dict = field(default_factory=dict)

    @property
    def glyph(self) -> str:
        return REASON_GLYPHS[self.kind]

    def text(self) -> str:
        """``✕ 3 failed (User Code Error)``, ``○ not run`` (no count when unknown)."""
        if self.kind == FAILED and self.count is not None:
            return f"{self.glyph} {failed_text(self.count, self.blames.items())}"
        words = {
            CANCELLED: "cancelled", STOPPED: "stopped at the first error",
            FAILED: "failed", MISSING: "missing", MISSING_INPUT: "missing input", NOT_RUN: "not run",
            CODE_CHANGED: "code changed", INPUTS_CHANGED: "inputs changed",
            EXCLUDED: "excluded", NEW: "new", NOT_SELECTED: "not selected",
        }[self.kind]
        if self.kind in (CANCELLED, STOPPED, CODE_CHANGED, INPUTS_CHANGED) or self.count is None:
            if self.kind in (CODE_CHANGED, INPUTS_CHANGED) and self.count:
                return f"{self.glyph} {words} ({self.count})"
            return f"{self.glyph} {words}"
        return f"{self.glyph} {self.count} {words}"

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "count": self.count,
            "glyph": self.glyph,
            "text": self.text(),
            "locations": [dict(loc) for loc in self.locations],
        }


@dataclass
class StepVerdict:
    """The one word for one step, why, and the per-output states behind it."""

    function_name: str
    word: str
    reasons: list[Reason] = field(default_factory=list)
    #: Locations with new input data waiting (never part of the word).
    new: int = 0
    excluded: int = 0
    #: Expected locations the step's selection, or an earlier step's, leaves out: told, never counted
    #: (user decision D1, 2026-12-21).
    not_selected: int = 0
    #: Places this step saved at that hold results of more than one save
    #: (``scidb.provenance.mixed``). Never part of the word: running the step
    #: again does not remove them.
    mixed: list = field(default_factory=list)
    #: Counted locations (planned minus excluded minus new).
    counted: int = 0
    present: int = 0
    #: ``{state: locations}``, the worst state per location across outputs:
    #: the counts every number above comes from. Empty with no planned set.
    state_counts: dict[str, int] = field(default_factory=dict)
    #: ``{blame: locations}`` of the failed ones.
    failed_by: dict = field(default_factory=dict)
    #: The variables the step reads, in its own order.
    inputs: list[str] = field(default_factory=list)
    #: Does this step need running? (red on the canvas)
    needs_running: bool = True
    outputs: list[VariableStatus] = field(default_factory=list)
    level: list[str] | None = None
    level_rule: str = ""
    notes: list[str] = field(default_factory=list)
    run_id: str | None = None

    @property
    def glyph(self) -> str:
        return VERDICT_GLYPHS[self.word]

    @property
    def label(self) -> str:
        return VERDICT_LABELS[self.word]

    def chip(self) -> str:
        """The node's ONE reason chip: the top reason, else exclusions,
        else what the selection leaves out (both informational),
        else ``""``. A step with no chip has no tooltip either. ＋ new is a second chip
        (:meth:`new_chip`), never folded in here."""
        if self.reasons:
            return self.reasons[0].text()
        if self.excluded:
            return Reason(EXCLUDED, self.excluded).text()
        if self.not_selected:
            return Reason(NOT_SELECTED, self.not_selected).text()
        return ""

    def new_chip(self) -> str:
        """The second chip. It says what to do, because a finished step with
        new data reads ✅ on a red ("needs running") node, which looks
        contradictory without it."""
        return f"＋{self.new} new · run to include" if self.new else ""

    def mixed_chip(self) -> str:
        """``⚠ 2 trials mixed``: its own chip, so a reason never hides it."""
        if not self.mixed:
            return ""
        keys = {(list(m.location) or ["place"])[-1] for m in self.mixed}
        key = keys.pop() if len(keys) == 1 else "place"
        n = len({tuple(m.location.items()) for m in self.mixed})
        return f"⚠ {n} {key if n == 1 else _plural(key)} mixed"

    def status_line(self) -> str:
        """``✅ Succeeded · 40 of 40 up to date · ＋4 new to process``: THE line."""
        parts = [f"{self.glyph} {self.label}"]
        if self.counted:
            parts.append(f"{self.present} of {self.counted} up to date")
        parts += [r.text() for r in self.reasons]
        if self.excluded:
            parts.append(Reason(EXCLUDED, self.excluded).text())
        if self.not_selected:
            parts.append(Reason(NOT_SELECTED, self.not_selected).text())
        if self.mixed:
            parts.append(self.mixed_chip())
        if self.new:
            parts.append(f"＋{self.new} new to process")
        return " · ".join(parts)

    def standing(self) -> list[dict]:
        """How the step stands now, as the parts of one sentence: ``[{state,
        text}]``, ``state`` naming the rows a part is about ("" for none).
        The same counts as :meth:`status_line`; an outdated part also says
        what changed, when it is one thing."""
        if not self.counted and not self.state_counts and not self.not_selected:
            return [{"state": "", "text": self.status_line()}]
        parts = [{"state": PRESENT, "text": f"{self.present} of {self.counted} up to date"}]
        for s in STATES:
            n = self.state_counts.get(s, 0)
            if s == PRESENT or not n:
                continue
            words = "out of date" if s == OUTDATED else LABELS[s]
            text = f"{GLYPHS[s]} {failed_text(n, self.failed_by.items()) if s == FAILED else f'{n} {words}'}"
            if s == OUTDATED and (why := self._outdated_text()):
                text += f": {why}"
            parts.append({"state": s, "text": text})
        if self.not_selected:
            said = [n for o in self.outputs for n in o.notes if n.startswith(f"{self.not_selected} not selected: ")]
            text = Reason(NOT_SELECTED, self.not_selected).text()
            parts.append({"state": "", "text": f"{REASON_GLYPHS[NOT_SELECTED]} {said[0]}" if said else text})
        return parts

    def _outdated_text(self) -> str:
        """What the outdated places have in common: the one place's own
        sentence, or what changed for all of them (times are on the rows)."""
        from scidb.provenance.changed_inputs import Change, change_text

        places = [loc for o in self.outputs for loc in o.locations if loc.state == OUTDATED]
        details = {loc.detail for loc in places}
        if len(details) == 1:
            return details.pop()
        changes = {tuple((c.variable, c.steps) for c in loc.changes) for loc in places}
        if len(changes) != 1 or not (same := changes.pop()):
            return ""
        text = change_text([Change(v, None, steps) for v, steps in same])
        return text if any(steps for _v, steps in same) else text.split(", after ")[0]

    def coverage_text(self) -> str:
        """``state_counts`` in words: "14 up to date, 2 failed, 3 not run"."""
        return ", ".join(
            f"{self.state_counts[s]} {'up to date' if s == PRESENT else LABELS[s]}"
            for s in STATES if self.state_counts.get(s)
        )

    def to_dict(self, location_limit: int | None = 2000) -> dict:
        return {
            "function_name": self.function_name,
            "word": self.word,
            "glyph": self.glyph,
            "label": self.label,
            "status_line": self.status_line(),
            "chip": self.chip(),
            "new_chip": self.new_chip(),
            "mixed_chip": self.mixed_chip(),
            "mixed_variables": sorted({m.variable for m in self.mixed}),
            "reasons": [r.to_dict() for r in self.reasons],
            "new": self.new,
            "excluded": self.excluded,
            "not_selected": self.not_selected,
            "counted": self.counted,
            "present": self.present,
            "state_counts": dict(self.state_counts),
            "coverage_text": self.coverage_text(),
            "standing": self.standing(),
            "inputs": list(self.inputs),
            "needs_running": self.needs_running,
            "level": None if self.level is None else list(self.level),
            "level_rule": self.level_rule,
            "notes": list(self.notes),
            "run_id": self.run_id,
            "outputs": [o.to_dict(limit=location_limit) for o in self.outputs],
        }


# ---------------------------------------------------------------------------
# Planned locations
# ---------------------------------------------------------------------------


def planned_locations(
    db: "DatabaseManager",
    keys: list[str],
    *,
    variables: "list[str] | None" = None,
    own: "Callable[[dict, list[str]], bool] | None" = None,
    max_planned: int = MAX_PLANNED,
) -> list[dict[str, Any]]:
    """The planned locations at *keys* (schema order), live from ``_schema``.
    THE rule (docs/claude/planning-keys.md), by key ROLE
    (``scidb.store.key_roles``):

    1. **Planning groups:** each existing combination of the planning keys
       among *keys* (one group, the whole dataset, when there are none).
    2. **Crossed keys:** inside a group, the product of each crossed key's
       values found in that group.
    3. **Ragged keys:** under each crossed combination (a condition), only
       the combinations of the ragged keys found there. A condition with none
       is ONE location that leaves the ragged keys out ("all trials"), unless
       a not-recorded location (4) already stands there. An absent key means
       every value; ``None`` means not recorded. With
       ``key_roles.ragged_shared`` off, "found" means *own(location, ragged
       keys)* says so (:func:`_own_values`), not "found in any variable".
    4. **Not recorded is found, never expected:** every location of
       *variables*' records with a not-recorded key
       (``scidb.store.unrecorded.blank_combinations``) is added as is, never
       crossed. ``variables=None``: every variable.

    Decided by key sets, not positions. ``[{}]`` for no keys (one call over
    the whole dataset). Raises ``ValueError`` above *max_planned*.
    """
    from scidb.provenance.inventory import strata_of
    from scidb.store.key_roles import PLANNING, RAGGED, key_roles, ragged_shared
    from scidb.store.unrecorded import blank_combinations

    order = list(db.dataset_schema_keys)
    keys = [k for k in order if k in set(keys)]
    if not keys:
        return [{}]
    roles = key_roles(db)
    planning = [k for k in keys if roles.get(k) == PLANNING]
    ragged = [k for k in keys if roles.get(k) == RAGGED]
    crossed = [k for k in keys if k not in planning and k not in ragged]
    levels = {k: [str(v) for v in db.distinct_schema_values(k)] for k in keys}

    # 1-2: the groups and each one's crossed values.
    if planning and crossed:
        strata = [(s.values, s.levels) for s in strata_of(db, planning, crossed, levels)]
    elif planning:
        strata = [
            (dict(zip(planning, (str(v) for v in combo))), {})
            for combo in db.distinct_schema_combinations(planning)
        ]
    else:
        strata = [({}, {k: levels[k] for k in crossed})]

    # 3: the ragged combinations found under each (group, condition).
    ragged_at: dict[tuple, list[tuple]] = {}
    shared = not ragged or own is None or ragged_shared(db)
    left_out: list[dict] = []
    if ragged:
        head = planning + crossed
        rank = {k: {v: i for i, v in enumerate(levels[k])} for k in ragged}
        for combo in db.distinct_schema_combinations(head + ragged):
            combo = tuple(str(v) for v in combo)
            if not shared:
                loc = dict(zip(head + ragged, combo))
                if not own(loc, ragged):
                    left_out.append(loc)
                    continue
            ragged_at.setdefault(combo[: len(head)], []).append(combo[len(head):])
        for found in ragged_at.values():
            found.sort(key=lambda t: tuple(rank[k].get(v, 0) for k, v in zip(ragged, t)))

    size = sum(math.prod(len(lv.get(k, [])) for k in crossed) for _v, lv in strata)
    if ragged:
        size += sum(len(v) for v in ragged_at.values())
    if size > max_planned:
        raise ValueError(
            f"{size:,} planned locations at {keys} (above {max_planned:,}); "
            f"declare a planning or ragged key, or iterate fewer keys"
        )

    out: list[dict[str, Any]] = []
    seen: set[tuple] = set()

    def _add(loc: dict) -> None:
        mark = _loc_key(loc, keys)
        if mark not in seen:
            seen.add(mark)
            out.append({k: loc[k] for k in keys if k in loc})

    blank = sorted(
        blank_combinations(db, variables, keys),
        key=lambda t: tuple((v is None, v or "") for v in t),
    )
    # A condition whose only records leave the ragged keys blank is planned by
    # step 4, at those records. The "all" row beside it is the same place, and
    # nothing could ever fill it: the step stayed red after every run
    # (2026-12-24, a loader whose path names no trial).
    blank_at = {
        tuple(str(loc[k]) for k in planning + crossed)
        for loc in (dict(zip(keys, combo)) for combo in blank)
        if all(loc[k] is None for k in ragged)
    }

    n_all_rows = 0
    for values, lv in strata:
        for combo in itertools.product(*(lv.get(k, []) for k in crossed)):
            loc = {**values, **dict(zip(crossed, combo))}
            if not ragged:
                _add(loc)
                continue
            found = ragged_at.get(tuple(loc[k] for k in planning + crossed), [])
            if not found and tuple(loc[k] for k in planning + crossed) not in blank_at:
                n_all_rows += 1
                _add(loc)  # the ragged keys left out: every value
            for r in found:
                _add({**loc, **dict(zip(ragged, r))})

    # 4: not recorded, found where a record actually sits.
    n_before = len(out)
    for combo in blank:
        _add(dict(zip(keys, combo)))
    Log.debug(
        f"[status] planned_locations({keys}): planning={planning} crossed={crossed} "
        f"ragged={ragged} groups={len(strata)} all-rows={n_all_rows} "
        f"not-recorded={len(out) - n_before} ragged_shared={shared} "
        f"left-out={len(left_out)}{f' (e.g. {left_out[0]})' if left_out else ''} "
        f"-> {len(out)} location(s)"
    )
    return out


def run_locations(
    db: "DatabaseManager", keys: list[str], *, outputs: list[str], inputs: list[str],
    files: "list[dict] | None" = None,
) -> list[dict[str, Any]]:
    """The locations a run iterating *keys* is expected to cover, by
    :func:`planned_locations`: the same ones the step's status judges, so a
    run's report and the status below it count the same combinations.
    *files*: the locations a run that reads files found on disk."""
    from scidb.store.key_roles import RAGGED, key_roles, ragged_shared

    roles = key_roles(db)
    own = None
    if any(roles.get(k) == RAGGED for k in keys) and not ragged_shared(db):
        presences = {x: _InputPresence(_records_by_location(db, x), keys, {}) for x in inputs}
        rules = [
            _own_values(db, v, keys, reads=[inputs] if inputs else [], presences=presences, files=files)
            for v in outputs
        ]
        if rules:
            def own(loc: dict, ragged: list[str]) -> bool:
                return any(rule(loc, ragged) for rule in rules)

    return planned_locations(db, keys, variables=[*outputs, *inputs], own=own)


def _own_values(
    db, variable: str, keys: list[str], *,
    reads: "list[list[str]]" = (), presences: "dict[str, _InputPresence] | None" = None,
    failures: list = (), files: "list[dict] | None" = None,
) -> "Callable[[dict, list[str]], bool]":
    """``own(location, ragged keys)`` for :func:`planned_locations`: whether
    *variable* itself is expected there when ragged values are not shared.

    It is where the variable has data, where its step can run (every input of
    one entry of *reads* has data), where the step last FAILED (it saved
    nothing, and must not vanish), and where one of its *files* is waiting.
    Only a record or failure naming every ragged key says anything about one."""
    from scidb.provenance.outcomes import outcome_for

    known: dict[str, Any] = {}

    def own(loc: dict, ragged: list[str]) -> bool:
        if not known:
            records = _records_by_location(db, variable)
            known["data"] = _InputPresence(
                {r: at for r, at in records.items() if all(at.get(k) is not None for k in ragged)}, keys, {}
            )
            known["failed"] = [o for o in failures if all(k in o.keys for k in ragged)]
        return (
            known["data"].newest_save(loc)[0]
            or any(all(presences[x].newest_save(loc)[0] for x in inputs) for inputs in reads)
            or outcome_for(known["failed"], loc) is not None
            or any(_same_place(f, loc) for f in files or [])
        )

    return own


#: Stands for a key a planned location leaves out (a ragged key's "all"
#: row) in comparison tuples, so it is never confused with ``None`` (not
#: recorded). No record ever carries it.
_ALL = object()


def _loc_key(loc: dict, keys: list[str]) -> tuple:
    return tuple(loc.get(k, _ALL) for k in keys)


# ---------------------------------------------------------------------------
# The step
# ---------------------------------------------------------------------------


@dataclass
class _Step:
    fn_name: str
    current_hash: str | None
    trusts_hash: bool
    outputs: list[str]
    inputs: list[str]
    invocation_ids: set | None
    level: list[str] | None
    level_rule: str
    last_run_utc: Any
    ever_ran: bool
    notes: list[str] = field(default_factory=list)
    #: ``{fn_name: callable}`` the caller handed in: the current source of the
    #: functions UPSTREAM of this step (:func:`_upstream_code_changed`).
    fn_registry: dict | None = None
    #: ``{invocation_id: call_id}`` of this step's own runs.
    site_of: dict[str, str] = field(default_factory=dict)
    #: ``{call_id: [input variable, ...]}`` of the same runs.
    site_inputs: dict[str, list[str]] = field(default_factory=dict)
    #: The call sites this step is limited to; None: every one of its function.
    call_ids: "frozenset[str] | None" = None
    #: Runs of the function as ANOTHER instance: their failures are not ours.
    other_runs: list[str] = field(default_factory=list)


def _call_ids(call_id) -> "frozenset[str] | None":
    """*call_id* as given to :func:`step_status`: one, several, or None for
    every call site. An EMPTY collection is a step that has not run."""
    if call_id is None or call_id == "":
        return None
    return frozenset([call_id]) if isinstance(call_id, str) else frozenset(call_id)


def _fn_identity(fn, fn_registry) -> tuple[str, Any]:
    from scifor.project.names import function_name

    if isinstance(fn, str):
        return fn, (fn_registry or {}).get(fn)
    name = function_name(fn) if getattr(fn, "__name__", None) else type(fn).__name__
    return name, fn


def _resolve_step(db, fn, outputs, call_id, fn_registry, inputs, level) -> _Step:
    from scidb.provenance import query as pq
    from scidb.provenance.run_summary import run_summaries
    from scidb.run.foreach_config import function_hash_for
    from scidb.run.schema_level import RULE_NOTHING, input_levels, resolve_schema_level
    from scifor.distribute import row_order_warning

    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    fn_name, fn_obj = _fn_identity(fn, fn_registry)
    notes: list[str] = []
    current_hash = None
    if fn_obj is not None:
        try:
            current_hash = function_hash_for(fn_obj)
        except Exception as e:  # an unhashable object: cannot say "code changed"
            Log.debug(f"[status] {fn_name}: no current hash ({type(e).__name__}: {e})")
    trusts_hash = fn_obj is not None and not hasattr(fn_obj, "hash")

    call_ids = _call_ids(call_id)
    site_of: dict[str, str] = {}
    site_inputs: dict[str, list[str]] = {}
    input_types: list[str] = []
    recorded_types: dict[str, str] = {}
    for c in pq.function_variant_configs(duck, fn_name):
        site = pq.config_call_id(fn_name, c)
        if call_ids is not None and site not in call_ids:
            continue
        site_of.update(dict.fromkeys(c.get("invocation_ids") or (), site))
        mine = site_inputs.setdefault(site, [])
        for t in (c.get("input_types") or {}).values():
            if isinstance(t, str) and t not in mine:
                mine.append(t)
            if isinstance(t, str) and t not in input_types:
                input_types.append(t)
        recorded_types.update(c.get("input_types") or {})
        by_row = row_order_warning(
            c.get("distribute"),
            reads_file=bool(c.get("path_inputs")),
            reads_data=bool(c.get("input_types")),
        )
        if by_row and by_row not in notes and pq.present_invocation_schema_pairs(
            duck, c.get("invocation_ids") or ()
        ):
            notes.append(by_row)
    inv_ids: set | None = None if call_ids is None else set(site_of)
    path_inputs = []
    stated_types: dict[str, str] = {}
    if inputs:
        from scidb.model.input_spec import type_name
        from scifor import PathInput

        for arg, spec in inputs.items():
            t = type_name(spec)
            if t:
                stated_types[arg] = t
            if t and t not in input_types:
                input_types.append(t)
            if isinstance(spec, PathInput):
                path_inputs.append(spec)

    if outputs:
        out_names = [getattr(o, "__name__", o) for o in outputs]
    else:
        out_names = _recorded_outputs(duck, fn_name, inv_ids)

    recorded, saved_at = pq.last_ran(duck, fn_name, schema_keys, invocation_ids=inv_ids)
    # Not run in this scope: it may still have saved in another.
    newest_save = _utc(saved_at) if saved_at else _newest_save(duck, fn_name, inv_ids)
    lv = input_levels(duck, input_types, path_inputs, schema_keys)
    resolved, rule = resolve_schema_level(schema_keys, stated=level, recorded=recorded, levels=lv)
    if rule == RULE_NOTHING:
        step_level = None
        notes.append(
            f"{fn_name}: no level to read (never run, no bound input): no planned locations yet"
        )
    else:
        step_level = list(resolved.keys)

    # Runs before the last clear are history, not status (plan D8: the
    # cleared marker is the one owner of "cleared").
    from scidb.store.deleted_records import last_clear

    marker = last_clear(duck)
    summaries = run_summaries(
        duck, fn_name, outputs=out_names or None, limit=1,
        since=marker.cleared_at if marker is not None else None,
        # A run that failed before its first combination ran nothing.
        reached_loop=True,
    )
    last_run = summaries[0].started_at if summaries else None
    ever_ran = bool(summaries) or bool(recorded is not None)
    other_runs: list[str] = []
    if call_ids is not None:
        # The function's newest run may be another instance's: this one last
        # ran when it last saved.
        from scidb.provenance.outcomes import other_site_runs

        last_run, ever_ran = newest_save, bool(inv_ids)
        other_runs = other_site_runs(duck, fn_name, call_ids, stated_types or recorded_types)
    Log.debug(
        f"[status] {fn_name} call_id={_sites_text(call_ids)}: outputs={out_names} inputs={input_types} "
        f"level={step_level} ({rule}) last_run={last_run} hash="
        f"{(current_hash or '-')[:12]}"
    )
    return _Step(
        fn_name=fn_name,
        current_hash=current_hash,
        trusts_hash=trusts_hash,
        outputs=out_names,
        inputs=input_types,
        invocation_ids=inv_ids,
        level=step_level,
        level_rule=rule,
        last_run_utc=last_run,
        ever_ran=ever_ran,
        notes=notes,
        fn_registry=fn_registry,
        site_of=site_of,
        site_inputs=site_inputs,
        call_ids=call_ids,
        other_runs=other_runs,
    )


def _sites_text(call_ids: "frozenset[str] | None") -> str:
    """The call sites asked about, for a log line."""
    return "-" if call_ids is None else ",".join(sorted(call_ids)) or "none"


def recorded_functions(db) -> list[str]:
    """Every function with a recorded invocation, glue aside: the names a
    caller needs in ``fn_registry`` for :func:`_upstream_code_changed` to
    compare the code upstream of a step, not only the step's own."""
    from scidb.provenance.query import SAVE_FUNCTION_NAME
    from scidb.run.glue import GLUE_PREFIX

    rows = db._duck.fetchall("SELECT DISTINCT function_name FROM _invocation")
    return sorted(
        r[0] for r in rows
        if r[0] and r[0] != SAVE_FUNCTION_NAME and not r[0].startswith(GLUE_PREFIX)
    )


def _upstream_code_changed(duck, record_ids: list[str], step: _Step, variable: str) -> dict[str, list[str]]:
    """``{record_id: [fn_name, ...]}``: the functions UPSTREAM of each record
    whose code has changed since they made the data it was computed from.

    The invariant this owns: a record is never current while something it
    was made from is outdated. A re-saved input already reaches every
    descendant (``changed_inputs.replaced_inputs_behind``); an edited upstream function did not,
    so SegmentedEMG read ↻ and SegmentedEMG_TimeNormalized, made from it,
    read ✓ (2026-12-12). Same comparison as the step's own "code changed":
    the hash stored with the invocation against ``function_hash_for`` of the
    function in ``step.fn_registry``. A function the registry does not hold
    cannot be judged and is not.

    Glue functions are skipped: their stored hash is the glue spec's own
    recipe (``scidb.run.glue``), which a registry function would never
    reproduce, so comparing would read outdated for ever.
    """
    registry = step.fn_registry or {}
    if not record_ids or not registry:
        return {}
    from scidb.provenance import query as pq
    from scidb.run.foreach_config import function_hash_for
    from scidb.run.glue import GLUE_PREFIX

    current: dict[str, str | None] = {}

    def _current(fn_name: str) -> str | None:
        if fn_name not in current:
            fn_obj = registry.get(fn_name)
            value = None
            if fn_obj is not None:
                try:
                    value = function_hash_for(fn_obj)
                except Exception as e:  # unhashable: cannot say "code changed"
                    Log.debug(f"[status] upstream {fn_name}: no current hash ({type(e).__name__}: {e})")
            current[fn_name] = value
        return current[fn_name]

    out: dict[str, list[str]] = {}
    unjudged: set[str] = set()
    for rid, chain in pq.code_versions_batch(duck, record_ids).items():
        for fn_name, stored in chain.items():
            if fn_name == step.fn_name or fn_name.startswith(GLUE_PREFIX):
                continue  # its own code is the step's "code changed"
            now = _current(fn_name)
            if now is None:
                unjudged.add(fn_name)
            elif stored and stored != now:
                out.setdefault(rid, []).append(fn_name)
    by_fn: dict[str, int] = {}
    for names in out.values():
        for fn_name in names:
            by_fn[fn_name] = by_fn.get(fn_name, 0) + 1
    if by_fn:
        Log.info(
            f"[status] {variable}: {len(out)} of {len(record_ids)} record(s) made from data "
            f"an edited upstream function produced: "
            + ", ".join(
                f"{n} x{c} (now {(current[n] or '-')[:12]})" for n, c in sorted(by_fn.items())
            )
        )
    if unjudged:
        Log.debug(
            f"[status] {variable}: upstream function(s) not in the registry, code not compared: "
            f"{sorted(unjudged)}"
        )
    return out


def _recorded_outputs(duck, fn_name: str, inv_ids: set | None) -> list[str]:
    rows = duck.fetchall(
        "SELECT DISTINCT io.invocation_id, r.type FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "WHERE inv.function_name = ?",
        [fn_name],
    )
    out: list[str] = []
    for inv, t in rows:
        if inv_ids is not None and inv not in inv_ids:
            continue
        if str(t).startswith("__"):  # glue / constant / PathInput entities
            continue
        if t not in out:
            out.append(t)
    return sorted(out)


def _newest_save(duck, fn_name: str, inv_ids: set | None) -> Any:
    """When this step last saved a result, as naive UTC. None: never under
    this wiring."""
    rows = duck.fetchall(
        "SELECT inv.invocation_id, MAX(rs.timestamp) AS ts "
        "FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record_save rs ON rs.record_id = io.output_record_id "
        "WHERE inv.function_name = ? GROUP BY inv.invocation_id ORDER BY ts DESC",
        [fn_name],
    )
    return next((_utc(ts) for inv, ts in rows if inv_ids is None or inv in inv_ids), None)


def _utc(ts: Any) -> datetime | None:
    """A ``_record_save`` timestamp (local-clock ISO text) as naive UTC, the
    clock ``_run_summary.started_at`` and ``_run_outcome.recorded_at`` use."""
    if ts is None:
        return None
    if isinstance(ts, datetime):
        dt = ts
    else:
        try:
            dt = datetime.fromisoformat(str(ts))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.astimezone()  # naive = local
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def _as_naive_utc(ts: Any) -> datetime | None:
    """A value already stored in naive UTC (``started_at`` / ``recorded_at``)."""
    if ts is None:
        return None
    if isinstance(ts, datetime):
        return ts.astimezone(timezone.utc).replace(tzinfo=None) if ts.tzinfo else ts
    try:
        return datetime.fromisoformat(str(ts))
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Per-variable facts
# ---------------------------------------------------------------------------


def _records_by_location(db, variable: str, by_sid: "dict | None" = None) -> dict[str, dict]:
    """``{record_id: location}`` of *variable*'s current records, or of
    *by_sid* (``{schema_id: [record_id]}``)."""
    from scidb.provenance import query as pq
    from scidb.provenance.locations import _combos_for_schema_ids

    if by_sid is None:
        by_sid = pq.current_records_by_schema_batch(db._duck, variable)
    if not by_sid:
        return {}
    combos = _combos_for_schema_ids(db, by_sid.keys())
    out = {}
    for sid, rids in by_sid.items():
        combo = dict(combos.get(sid, ()))
        for rid in rids:
            out[rid] = combo
    return out


def _project(loc: dict, keys: list[str], partial: "set[str] | frozenset" = frozenset()) -> tuple | None:
    """A record's location at *keys* (``None`` at a not-recorded key), or
    None when it lacks a key that is not *partial* for its variable (a
    coarser record; ``scidb.store.unrecorded``)."""
    if any(loc.get(k) is None and k not in partial for k in keys):
        return None
    # With no keys (a step that runs once, over the whole dataset) every
    # record is at the dataset location, ``()``. ``all()`` over no keys is
    # True, so without ``keys and`` no record ever landed there: the step
    # read "not run" right after a run (2026-12-08, Best Player e2e C2;
    # tests/test_data_view_dataset_level.py).
    if keys and all(loc.get(k) is None for k in keys):
        return None
    return tuple(loc.get(k) for k in keys)


class _InputPresence:
    """Where an input has data, at the step's keys: a record matches a
    planned location when every key both name agrees (a coarser record
    broadcasts; one with no shared key matches everywhere)."""

    def __init__(self, records: dict[str, dict], keys: list[str], saved: dict):
        self.by_keyset: dict[tuple, dict[tuple, Any]] = {}
        for rid, loc in records.items():
            ks = tuple(k for k in keys if loc.get(k) is not None)
            proj = tuple(loc[k] for k in ks)
            at = _utc(saved.get(rid))
            slot = self.by_keyset.setdefault(ks, {})
            prev = slot.get(proj)
            if prev is None or (at is not None and (prev[1] is None or at > prev[1])):
                slot[proj] = (rid, at)
        self.empty = not records

    def newest_save(self, loc: dict) -> tuple[bool, datetime | None]:
        """(has data here, newest save of the matching records)."""
        found, newest = False, None
        for ks, slot in self.by_keyset.items():
            hit = slot.get(tuple(loc.get(k) for k in ks))
            if hit is not None:
                found = True
                if hit[1] is not None and (newest is None or hit[1] > newest):
                    newest = hit[1]
        return found, newest


def _failures(duck, schema_keys, variable: str, step: _Step) -> list:
    """The step's failed locations: raised an error, or computed a value the
    save dropped (``outcomes.NOT_SAVED``; its ``describe`` says which)."""
    from scidb.provenance.outcomes import FAILED as OUTCOME_FAILED
    from scidb.provenance.outcomes import NOT_SAVED, latest_outcomes

    return [
        o for o in latest_outcomes(duck, schema_keys, variable, not_runs=step.other_runs)
        if o.function_name == step.fn_name and o.outcome in (OUTCOME_FAILED, NOT_SAVED)
    ]


def nothing_kept(db, fn_name: str, variable: str, invocation_ids, presences: dict, not_runs=()):
    """``f(location) -> Outcome | None``: the newest run of *fn_name* found
    nothing there that its derived-key filter (``scidb.Keep``) keeps, and no
    input was saved there since. Nothing is owed at such a place: without this
    a step filtered to one cohort would read "not run" at the others for ever.

    Always None for a step whose recorded runs (*invocation_ids*; None: every
    one of the function's) filter nothing, or whose key has changed since."""
    from scidb.provenance import query as pq
    from scidb.provenance.keep_drift import changed_invocations
    from scidb.provenance.outcomes import NO_DATA, latest_outcomes, outcome_for

    filtered = {inv for inv, _param, _sel in pq.filtered_edges(db._duck)}
    if invocation_ids is not None:
        filtered &= set(invocation_ids)
    if not filtered or filtered <= set(changed_invocations(db)):
        return lambda loc: None
    empty = [
        o for o in latest_outcomes(db._duck, list(db.dataset_schema_keys), variable, not_runs=not_runs)
        if o.function_name == fn_name and o.outcome == NO_DATA
    ]

    def at(loc: dict):
        found = outcome_for(empty, loc) if empty else None
        when = _as_naive_utc(found.recorded_at) if found is not None else None
        if when is None:
            return None
        saves = [p.newest_save(loc)[1] for p in presences.values()]
        return found if all(s is None or s <= when for s in saves) else None

    return at


def _read_by(duck, invocation_ids) -> "dict[str, dict[tuple[str, Any], set[str]]]":
    """``{invocation_id: {(variable, schema_id): {record_id, ...}}}``: the
    variable records each run read. An input that passed through glue counts as
    the variable the glue read."""
    from scidb.provenance.graph import EDGE_VARIABLE, LINEAGE_EDGE_MACRO
    from scidb.provenance.query import GLUE_RECORD_TYPES

    ids = sorted(set(invocation_ids))
    if not ids:
        return {}
    out: dict[str, dict] = {}
    for inv, vtype, sid, rid in duck.fetchall(
        f"WITH RECURSIVE read(root, record_id, type, schema_id) AS ("
        f"SELECT e.invocation_id, r.record_id, r.type, r.schema_id "
        f"FROM {LINEAGE_EDGE_MACRO}() e JOIN _record r ON r.record_id = e.input_record_id "
        f"WHERE e.kind = '{EDGE_VARIABLE}' AND e.invocation_id IN (SELECT unnest(?::VARCHAR[])) "
        "UNION "
        "SELECT read.root, r.record_id, r.type, r.schema_id FROM read "
        "JOIN _invocation_output io ON io.output_record_id = read.record_id "
        "JOIN _invocation_input ii ON ii.invocation_id = io.invocation_id "
        "JOIN _record r ON r.record_id = ii.input_record_id "
        "WHERE read.type IN (SELECT unnest(?::VARCHAR[]))) "
        "SELECT root, type, schema_id, record_id FROM read",
        [ids, list(GLUE_RECORD_TYPES)],
    ):
        out.setdefault(inv, {}).setdefault((vtype, sid), set()).add(rid)
    return out


def _made_words(fn_name: str) -> str:
    """What a step's result is called in "changed after …"."""
    from scidb.model.roles import function_role

    return "this figure was drawn" if function_role(fn_name) == "plot" else "this was made"


def _unread_inputs(db, step: _Step, at_loc: "dict[tuple, list[str]]", produced: dict) -> "tuple[dict, dict]":
    """``({location: [variable, ...]}, {location: changes})``. First: where a step read a variable that now
    has, at the very place it was read from, a current version the step has not
    read: its maker ran with another Parameter value, added or instead.
    Second: where that is so of a step further back
    (``changed_inputs.unread_behind``).

    ``changed_inputs.replaced_inputs_behind`` cannot see this. A record of another variant replaces
    nothing, so the step read "succeeded" from the old value's data
    (2026-12-21). "Current" is what an unnamed load returns."""
    from scidb.provenance.changed_inputs import current_by_place, unread_behind

    read_by = _read_by(db._duck, [produced[r][0] for rids in at_loc.values() for r in rids])
    current: dict[str, dict] = {}
    further: dict[str, dict] = {}
    memo: dict = {}
    out: dict[tuple, list[str]] = {}
    before: dict[tuple, tuple] = {}
    for loc, rids in at_loc.items():
        read: dict[tuple, set] = {}
        for rid in rids:
            for where, records in read_by.get(produced[rid][0], {}).items():
                read.setdefault(where, set()).update(records)
        behind = set()
        for (variable, sid), records in read.items():
            if variable not in step.inputs:
                continue
            if variable not in current:
                current[variable] = current_by_place(db, variable)
                further[variable] = unread_behind(db, variable, memo)
            if set(current[variable].get(sid, ())) - records:
                behind.add(variable)
            if above := further[variable].get(sid):
                before[loc] = tuple(dict.fromkeys((*before.get(loc, ()), *above)))
        if behind:
            out[loc] = sorted(behind)
    if out:
        Log.info(
            f"[status] {step.fn_name}: {len(out)} location(s) have a version of "
            f"{sorted({v for vs in out.values() for v in vs})} it has not read"
        )
    if before:
        Log.info(
            f"[status] {step.fn_name}: {len(before)} location(s) rest on an earlier step that has not "
            f"read a version of {sorted({c.variable for cs in before.values() for c in cs})}"
        )
    return out, before


def variable_status(
    db: "DatabaseManager",
    step: _Step,
    variable: str,
    *,
    variant: dict | None = None,
    location_filter: Any = None,
    within: Any = None,
    timings: dict | None = None,
) -> VariableStatus:
    """Every planned location of *variable* as *step* writes it.
    *location_filter*: only these. *within*: the part of it that is the tab's
    scope, given when the rest is the step's own selection."""
    from scidb.provenance import query as pq
    from scidb.provenance.changed_inputs import change_text, replaced_inputs_behind, run_text, steps_to_run
    from scidb.provenance.left_out import first_left_out, left_out_words
    from scidb.provenance.outcomes import outcome_for
    from scidb.store.exclusions import governing_exclusions

    timings = timings if timings is not None else {}
    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    vs = VariableStatus(variable=variable, function_name=step.fn_name, keys=list(step.level or []))
    if step.level is None:
        vs.resolved = False
        vs.notes.extend(step.notes)
        return vs
    keys = list(step.level)

    def _tick(phase: str, t0: float) -> None:
        timings[phase] = timings.get(phase, 0.0) + time.perf_counter() - t0

    # The step's own current records of this variable, projected onto keys.
    t0 = time.perf_counter()
    records = _records_by_location(db, variable)
    # Records of this step that another instance of its function saved over.
    replaced = _records_by_location(
        db, variable, pq.replaced_by_another_site(duck, variable, step.site_of)
    )
    if step.call_ids is not None and replaced:
        # Judging one instance: its own runs count, whoever saved last.
        records = {**records, **replaced}
        vs.notes.append(
            f"{len(replaced)} of {step.fn_name}'s {variable} record(s) were saved over by another "
            f"{step.fn_name} step that writes {variable}; a load returns the newer ones"
        )
        Log.info(f"[status] {step.fn_name} -> {variable}: {vs.notes[-1]}")
    produced = pq.producing_invocation_batch(duck, list({**records, **replaced}))
    mine = {
        rid: loc for rid, loc in records.items()
        if rid in produced and produced[rid][1] == step.fn_name
        and (step.invocation_ids is None or produced[rid][0] in step.invocation_ids)
    }
    makers = {rid: produced[rid][1] if rid in produced else None for rid in records}
    others = {
        rid: (None if makers[rid] == SAVE_FUNCTION_NAME else makers[rid], loc)
        for rid, loc in records.items() if makers[rid] != step.fn_name
    }
    if variant:
        # A variant card's selection (or a branch-params pin: the same
        # vocabulary) -> its records, by THE resolver (records_for_variant),
        # so the data view and a load agree on what "this variant" holds.
        keep = set(pq.records_for_variant(db, variable, variant))
        n_before = len(mine)
        mine = {r: loc for r, loc in mine.items() if r in keep}
        others = {r: other for r, other in others.items() if r in keep}
        Log.debug(f"[status] {variable}: variant {variant} keeps {len(mine)} of {n_before} record(s)")
    vs.record_locations = mine
    vs.other_records = others
    from scidb.store.unrecorded import partial_keys

    # The inputs count too: a step fed only not-recorded data so far saves
    # records that are ALL blank there, which alone would read as "coarser".
    partial = {
        k for ks in partial_keys(db, [variable, *step.inputs], keys).values() for k in ks
    }
    at_loc: dict[tuple, list[str]] = {}
    for rid, loc in mine.items():
        proj = _project(loc, keys, partial)
        if proj is not None:
            at_loc.setdefault(proj, []).append(rid)
    ran_at = {k: list(v) for k, v in at_loc.items()}
    for rid, loc in replaced.items():
        proj = _project(loc, keys, partial)
        if proj is not None and rid not in mine:
            ran_at.setdefault(proj, []).append(rid)
    _tick("present", t0)

    t0 = time.perf_counter()
    rid_list = list(mine)
    superseded = replaced_inputs_behind(duck, rid_list)
    # One variant's view asks about that variant's data, not the others.
    unread, unread_before = ({}, {}) if variant else _unread_inputs(db, step, at_loc, produced)
    from scidb.provenance.excluded_inputs import changed_by_exclusions

    by_exclusion = changed_by_exclusions(db, rid_list, location_filter)
    _tick("superseded", t0)
    t0 = time.perf_counter()
    upstream_code = _upstream_code_changed(duck, rid_list, step, variable)
    from scidb.provenance.keep_drift import redefined_batch

    redefined = redefined_batch(db, rid_list)
    _tick("upstream_code", t0)
    t0 = time.perf_counter()
    saved = pq.saved_at_batch(duck, rid_list) if rid_list else {}
    failures = _failures(duck, schema_keys, variable, step)
    _tick("facts", t0)

    t0 = time.perf_counter()
    presences: dict[str, _InputPresence] = {}
    for x in step.inputs:
        x_records = _records_by_location(db, x)
        x_saved = pq.saved_at_batch(duck, list(x_records)) if x_records else {}
        presences[x] = _InputPresence(x_records, keys, x_saved)
    kept_nothing = nothing_kept(
        db, step.fn_name, variable, step.invocation_ids, presences, not_runs=step.other_runs
    )
    _tick("inputs", t0)

    t0 = time.perf_counter()
    unfinished = _unfinished_sites(step, keys, ran_at, produced, presences, variant)
    unloaded, files_known, never = _unloaded_files(db, step, len(at_loc))
    if unloaded is not None:
        failures = _failures_with_a_file(db, step, failures, mine)
    _tick("states", t0)
    # What one run reads: the step as wired now, or any one of its call sites
    # (two uses of a function may read different variables).
    reads = [r for r in (step.inputs, *step.site_inputs.values()) if r and set(r) <= set(presences)]

    t0 = time.perf_counter()
    try:
        planned = planned_locations(
            db, keys, variables=[variable, *step.inputs],
            own=_own_values(db, variable, keys, reads=reads, presences=presences,
                            failures=failures, files=unloaded),
        )
    except ValueError as e:
        vs.resolved = False
        vs.notes.append(str(e))
        Log.warn(f"[status] {step.fn_name} -> {variable}: {e}")
        return vs
    if within is not None:
        vs.not_selected = _not_selected(
            db, step, keys, [*planned, *(unloaded or [])], location_filter, within, variable
        )
    if location_filter is not None:
        planned = [p for p in planned if location_filter.matches(p)]
    from scidb.store.key_roles import planning_keys as _planning_keys
    from scidb.store.unrecorded import mixed_groups

    vs.notes.extend(
        mixed_groups(db, [variable, *step.inputs], keys,
                     [k for k in _planning_keys(db) if k in keys])
    )
    _tick("planned", t0)

    t0 = time.perf_counter()
    exclusions = governing_exclusions(
        planned, schema_keys, db, outputs=[variable], inputs=step.inputs
    )
    _tick("exclusions", t0)

    t0 = time.perf_counter()
    last_run = _as_naive_utc(step.last_run_utc)
    filtered_out: list[dict] = []
    ruled_out: list[tuple[dict, str]] = []  # (location, why this step's files never cover it)
    excluded_with_data: list[dict] = []
    left_out_before: list[tuple[dict, tuple[str, ...]]] = []  # (location, the earlier steps)
    excluded_with_input: list[tuple[dict, str]] = []  # (location, the input that has data)
    for loc, excl in zip(planned, exclusions):
        key = _loc_key(loc, keys)
        rids = at_loc.get(key, [])
        if excl is not None:
            if rids:
                excluded_with_data.append(loc)
            else:
                held_by = next((x for x, p in presences.items() if p.newest_save(loc)[0]), None)
                if held_by is not None:
                    excluded_with_input.append((loc, held_by))
            vs.locations.append(LocationStatus(
                location=loc, state=EXCLUDED, record_ids=rids,
                detail=excl.describe(variable), exclusion=excl.to_dict(variable),
            ))
            continue
        failure = outcome_for(failures, loc)
        if rids:
            newest_save = max((_utc(saved.get(r)) for r in rids if saved.get(r)), default=None)
            failed_since = (
                failure is not None and newest_save is not None
                and _as_naive_utc(failure.recorded_at) is not None
                and _as_naive_utc(failure.recorded_at) > newest_save
            )
            def _code_changed(r):
                return step.current_hash is not None and bool(produced[r][2]) and produced[r][2] != step.current_hash

            # Judged by the newest of what is here: a result made from what is
            # current now is up to date, whatever older versions sit beside it.
            # A run cannot remove those (a hand save upstream leaves the old
            # result as another version), so they never ask for one.
            stale = [
                r for r in rids
                if _code_changed(r) or superseded.get(r) or upstream_code.get(r) or by_exclusion.get(r)
                or redefined.get(r)
            ]
            if len(stale) < len(rids):
                stale = []
            code_changed = any(_code_changed(r) for r in stale)
            inputs_changed = any(superseded.get(r) for r in stale)
            excluded_since = next((by_exclusion[r] for r in stale if r in by_exclusion), None)
            redefined_as = next((redefined[r] for r in stale if r in redefined), None)
            upstream_fns = sorted({f for r in stale for f in upstream_code.get(r, ())})
            if failed_since:
                vs.locations.append(LocationStatus(
                    location=loc, state=FAILED, record_ids=rids, error=failure.reason, blame=failure.error_kind,
                    detail=failure.describe() + " (an older record is still here)",
                ))
            elif (lacking := unfinished(loc)):
                vs.locations.append(LocationStatus(
                    location=loc, state=NOT_RUN, record_ids=rids,
                    detail=f"{lacking} of {step.fn_name}'s variants have not run here",
                ))
            elif (
                code_changed or inputs_changed or excluded_since or redefined_as
                or unread.get(key) or upstream_fns or unread_before.get(key)
            ):
                by = CODE_CHANGED if code_changed else INPUTS_CHANGED
                changes: tuple = ()
                if code_changed:
                    detail = f"{step.fn_name}'s code changed since this was made"
                elif inputs_changed:
                    changes = tuple(dict.fromkeys(c for r in stale for c in superseded.get(r) or ()))
                    detail = change_text(
                        changes, made=_made_words(step.fn_name),
                        made_at=max((str(saved[r]) for r in stale if saved.get(r)), default=None),
                    )
                elif excluded_since:
                    detail = excluded_since
                elif redefined_as:
                    detail = redefined_as
                elif unread.get(key):
                    detail = (
                        f"{', '.join(unread[key])} has a version here that {step.fn_name} "
                        f"has not used yet"
                    )
                elif not upstream_fns:
                    changes = unread_before[key]
                    names = ", ".join(dict.fromkeys(c.variable for c in changes))
                    steps_first = steps_to_run(changes)
                    detail = (
                        f"{names} has a version here that {steps_first[0]} has not used yet. "
                        f"{run_text(steps_first)}"
                    )
                else:
                    names = ", ".join(upstream_fns)
                    detail = (
                        f"made from data that {names} produced before its code changed: "
                        f"run {names} again first"
                    )
                vs.locations.append(LocationStatus(
                    location=loc, state=OUTDATED, record_ids=rids, outdated_by=by, detail=detail, changes=changes,
                ))
            else:
                vs.locations.append(LocationStatus(location=loc, state=PRESENT, record_ids=rids))
            continue
        if failure is not None:
            vs.locations.append(LocationStatus(
                location=loc, state=FAILED, error=failure.reason, blame=failure.error_kind, detail=failure.describe(),
            ))
            continue
        if kept_nothing(loc) is not None:
            filtered_out.append(loc)
            continue
        missing = None
        newest_input = None
        for x, pres in presences.items():
            has, newest = pres.newest_save(loc)
            if not has:
                missing = x
                break
            if newest is not None and (newest_input is None or newest > newest_input):
                newest_input = newest
        if missing is not None:
            lacking = [x for x, pres in presences.items() if not pres.newest_save(loc)[0]]
            if by := first_left_out(lacking, loc):
                left_out_before.append((loc, by))
                continue
            vs.locations.append(LocationStatus(
                location=loc, state=MISSING_INPUT, missing_input=missing,
                detail=f"not computed: {missing} has no data here",
            ))
            continue
        is_new = (
            step.ever_ran and last_run is not None and newest_input is not None
            and newest_input > last_run
        )
        if unloaded is not None and not any(_same_place(c, loc) for c in unloaded):
            # The plan is every combination of the key values, and files are
            # rarely that even (S01 has trial 003, S02 does not). Nothing is
            # owed where there is nothing to load.
            if why := never(loc):
                ruled_out.append((loc, why))
            vs.locations.append(LocationStatus(
                location=loc, state=MISSING_INPUT, missing_input="a file",
                detail=(
                    f"not loaded by this step: {why}" if why
                    else "no file to load here" if files_known
                    else "can't tell if there is a file here: the data folder can't be read"
                ),
            ))
        elif is_new:
            vs.locations.append(LocationStatus(
                location=loc, state=NEW,
                detail="input data added since the last run; the next run processes it",
            ))
        else:
            vs.locations.append(LocationStatus(
                location=loc, state=NOT_RUN,
                detail=(
                    f"{step.fn_name} has never run here" if presences
                    else f"no {variable} here"
                ),
            ))
    if ruled_out:
        Log.info(
            f"[status] {step.fn_name} -> {variable}: {len(ruled_out)} location(s) its files never "
            f"cover, e.g. {_location_words(ruled_out[0][0])}: {ruled_out[0][1]}"
        )
    vs.locations.extend(_new_files(step, keys, unloaded or [], at_loc, planned, location_filter, failures))
    vs.nothing_owed = len(filtered_out) + len(left_out_before)
    # Only this tab's records: another tab's trials are not missing here.
    from scidb.store import key_scope

    tab = key_scope.current()
    vs.saved_keys = saved_keys(
        keys, {r: at for r, at in mine.items() if key_scope.matches(at, tab)}, schema_keys
    )
    if vs.saved_keys != keys:
        vs.locations = _at_saved_keys(db, vs, step, keys, location_filter)
    if left_out_before:
        vs.not_selected = [*vs.not_selected, *(loc for loc, _by in left_out_before)]
        vs.notes.append(left_out_words((n for _loc, by in left_out_before for n in by), len(left_out_before)))
        Log.info(f"[left_out] {step.fn_name} -> {variable}: {vs.notes[-1]}, e.g. {_location_words(left_out_before[0][0])}")
    if filtered_out:
        vs.notes.append(
            f"{len(filtered_out)} location(s) hold nothing the step's derived-key filter "
            f"keeps (e.g. {_location_words(filtered_out[0])}): not counted"
        )
        Log.info(f"[status] {step.fn_name} -> {variable}: {vs.notes[-1]}")
    if excluded_with_data:
        vs.notes.append(
            f"{len(excluded_with_data)} excluded location(s) hold data (e.g. "
            f"{_location_words(excluded_with_data[0])}); "
            f"runs skip them. Include them again if the data belongs in the analysis."
        )
        Log.info(f"[status] {step.fn_name} -> {variable}: {vs.notes[-1]}")
    if excluded_with_input:
        first, held_by = excluded_with_input[0]
        vs.notes.append(
            f"{len(excluded_with_input)} excluded location(s) have input data (e.g. "
            f"{held_by} at {_location_words(first)}); "
            f"runs skip them. Include them again if they belong in the analysis."
        )
        Log.info(f"[status] {step.fn_name} -> {variable}: {vs.notes[-1]}")
    _tick("states", t0)
    return vs


def _unfinished_sites(step: _Step, keys, ran_at: dict, produced: dict, presences: dict, variant):
    """``f(location) -> "1 of 2"`` when only some of the step's
    call sites (a Parameter set to 20 and 30 is two) have run at a location
    where all of them could, else ``""``.

    Pooled, one value's records hid the other's gap: k=2 run for one subject
    read "succeeded" because k=1 had run for every one. *ran_at* is ``{location
    tuple: record ids}``, with the records one site saved over another's. A site
    with none does not count (a value no longer in use has none), and only
    where their own inputs have data. A site that reads no variable (a loader)
    has nothing to say where it should run; its files do
    (:func:`_unloaded_files`). One variant asked for is judged alone."""
    def site(rid: str) -> "str | None":
        return step.site_of.get(produced[rid][0])

    live = {site(r) for rids in ran_at.values() for r in rids} - {None}
    judged = {s for s in live if step.site_inputs.get(s)}
    if variant or len(judged) < 2:
        return lambda loc: ""

    def lacking(loc: dict) -> str:
        here = {site(r) for r in ran_at.get(_loc_key(loc, keys), ())}
        gone = [
            s for s in judged - here
            if all(presences[x].newest_save(loc)[0] for x in step.site_inputs[s] if x in presences)
        ]
        return f"{len(gone)} of {len(judged)}" if gone else ""

    return lacking


def _same_place(combo: dict, loc: dict) -> bool:
    """Whether they agree on every key both name."""
    return all(str(combo[k]) == str(v) for k, v in loc.items() if v is not None and combo.get(k) is not None)


def _location_words(loc: dict) -> str:
    return ", ".join(f"{k}={v}" for k, v in loc.items() if v is not None)


def _file_sites(db, step: _Step) -> "list[str | None]":
    """The call sites whose files *step* answers for: not one whose results were
    deleted and made again another way (``query.invocations_not_replaced``). It
    has nothing loaded, so all its files read as "new" (2026-12-21:
    loadGaitRiteOneFile, "+2 new" after a full run). None: every call site of
    the function, pooled; ``pathinput_configs`` applies the same rule there."""
    from scidb.provenance.query import invocations_not_replaced

    if step.call_ids is None:
        return [None]
    here = {inv: s for inv, s in step.site_of.items() if s in step.call_ids}
    sites = {here[inv] for inv in invocations_not_replaced(db._duck, here)}
    if here and sites != set(here.values()):
        Log.debug(
            f"[status] {step.fn_name}: files not checked for replaced call site(s) "
            f"{sorted(set(here.values()) - sites)}"
        )
    return sorted(sites or step.call_ids)


def _unloaded_files(
    db, step: _Step, n_loaded: int
) -> "tuple[list[dict] | None, bool, Callable[[dict], str | None]]":
    """``(the locations of a loader's files on disk that it has never loaded,
    whether every file could be looked for, why a location can never have
    one)``. The third asks the PathInputs, not the disk
    (``PathInput.never_matches``): a 6MWT loader has nothing to load at ROM.

    The first is None when *step* is
    not a file loader that has run. The second is False when the files cannot be
    reached: "cannot tell" is not "everything is missing", nor "no file".
    ``state._discovery_gate`` owns the walk, its cache and the exclusions."""
    from scifor import PathInput

    from scidb.provenance.locations import pathinput_configs
    from scidb.provenance.state import _discovery_gate

    if any(step.site_inputs.values()) or not step.site_of:
        return None, True, lambda loc: None
    sites = _file_sites(db, step)
    try:
        configs = [c for site in sites for c, _k in pathinput_configs(db._duck, step.fn_name, call_id=site)]
        if not configs:
            return None, True, lambda loc: None
    except ValueError:  # an unparseable stored spec: _discovery_gate says so
        return None, True, lambda loc: None
    found = [
        _discovery_gate(step.fn_name, db, realized_count=n_loaded, call_id=site) for site in sites
    ]
    path_inputs = [[v for v in c.values() if isinstance(v, PathInput)] for c in configs]

    def never(loc: dict) -> "str | None":
        # A call needs every one of its files, and any call would do.
        whys = [next((w for pi in pis if (w := pi.never_matches(loc))), None) for pis in path_inputs]
        return "; ".join(dict.fromkeys(whys)) if whys and all(whys) else None

    combos = _in_scope_places([combo for combos in found for combo in combos or []], step.fn_name)
    return combos, None not in found, never


def _in_scope_places(combos: list[dict], fn_name: str) -> list[dict]:
    """*combos* (one per file) at the places a run in the current key scope
    would save them: a scoped key the path does not name takes the scope's
    values, by the run's own rule (``scifor.fix_discovered_combos``). Without
    it PLT003's workbook in a functional_bilateral tab read "task (all)", and
    its failed run was not seen (2026-12-27)."""
    from scifor.foreach import fix_discovered_combos

    from scidb.store import key_scope

    scope = key_scope.current()
    if not scope or not combos:
        return combos
    out: list[dict] = []
    for combo in combos:
        unnamed = {k: v for k, v in scope.items() if combo.get(k) is None}
        out.extend(fix_discovered_combos([combo], unnamed, set()))
    Log.debug(f"[status] {fn_name}: {len(combos)} unloaded file(s) -> {len(out)} place(s) "
              f"within {key_scope.describe(scope)}")
    return out


def _failures_with_a_file(db, step: _Step, failures: list, records: dict[str, dict]) -> list:
    """*failures* of a file loader, without those at a place that has no file
    and no record. A run whose data folder was wrong fails everywhere it tried,
    and no later run goes back to the places that never had a file, so the ✕
    stayed for good (2026-12-21: RawEMG at 20 locations, RawXSENS beside it
    clean). Every failure is kept while the files cannot be listed."""
    from scidb.provenance.state import files_on_disk

    if not failures:
        return failures
    places = list(records.values())
    for site in _file_sites(db, step):
        files = files_on_disk(step.fn_name, db, site)
        if files is None:
            return failures
        places.extend(files)
    # _same_place, by lookup: {the keys a place and a failure share: the places' values}.
    named = [{k: str(v) for k, v in p.items() if v is not None} for p in places]
    held: dict[tuple, set[tuple]] = {}

    def _something_at(keys: dict) -> bool:
        for shared in {tuple(sorted(set(p) & set(keys))) for p in shapes}:
            if shared not in held:
                held[shared] = {tuple(p[k] for k in shared) for p in named if set(shared) <= set(p)}
            if tuple(str(keys[k]) for k in shared) in held[shared]:
                return True
        return False

    shapes = {tuple(p) for p in named}
    kept, gone = [], []
    for o in failures:
        (kept if _something_at(o.keys) else gone).append(o)
    if gone:
        Log.info(
            f"[status] {step.fn_name}: {len(gone)} old failure(s) not shown, "
            f"no file there now (e.g. {_location_words(gone[0].keys)}: {gone[0].reason})"
        )
    return kept


def _not_selected(db, step: _Step, keys, expected, selected, within, variable: str) -> list[dict]:
    """The *expected* locations (planned ones and files on disk) that the
    step's selection leaves out. One outside the tab's scope (*within*) is
    another tab's, and an excluded one is ⊘ already: neither is listed."""
    from scidb.store.exclusions import governing_exclusions

    left: dict[tuple, dict] = {}
    for place in expected:
        loc = {k: str(place[k]) if place[k] is not None else None for k in keys if k in place}
        if within.matches(loc) and not selected.matches(loc):
            left.setdefault(_loc_key(loc, keys), loc)
    locs = list(left.values())
    found = governing_exclusions(
        locs, list(db.dataset_schema_keys), db, outputs=[variable], inputs=step.inputs
    )
    out = [loc for loc, ex in zip(locs, found, strict=True) if ex is None]
    if out:
        Log.info(
            f"[status] {step.fn_name} -> {variable}: {len(out)} expected location(s) not "
            f"selected, e.g. {_location_words(out[0])}"
        )
    return out


def _new_files(
    step: _Step, keys, unloaded, at_loc, planned, location_filter, failures: list = ()
) -> list[LocationStatus]:
    """*unloaded* files at locations no record has named yet: ✕ failed where
    the step's last run failed, else ＋ new. ``_schema`` has never heard of
    them (a failed first run saves nothing), so they are in no planned set."""
    from scidb.provenance.outcomes import outcome_for

    known = {_loc_key(p, keys) for p in planned} | set(at_loc)
    out: list[LocationStatus] = []
    for combo in unloaded:
        loc = {k: str(combo[k]) for k in keys if combo.get(k) is not None}
        mark = _loc_key(loc, keys)
        if mark in known or (location_filter is not None and not location_filter.matches(loc)):
            continue
        known.add(mark)
        failure = outcome_for(failures, loc)
        if failure is not None:
            out.append(LocationStatus(
                location=loc, state=FAILED, error=failure.reason, blame=failure.error_kind, detail=failure.describe(),
            ))
            continue
        out.append(LocationStatus(
            location=loc, state=NEW,
            detail="a file on disk that has not been loaded; the next run loads it",
        ))
    if out:
        failed = sum(o.state == FAILED for o in out)
        Log.info(f"[status] {step.fn_name}: {len(out)} file location(s) on disk not loaded yet "
                 f"({failed} failed, {len(out) - failed} new), e.g. {out[0].location}")
    return out


# ---------------------------------------------------------------------------
# The verdict
# ---------------------------------------------------------------------------


def saved_keys(run_keys: list[str], record_locations: dict[str, dict], schema_keys: list[str]) -> list[str]:
    """THE keys a variable's records are SAVED at (schema order).

    Usually the step's level (*run_keys*). A step that saves below the level
    it runs at (``distribute``: run per session, one record per trial) has
    records at deeper keys (bug 2026-12-06, ``loadGaitRiteOneFile``). Only
    ever deeper: a record coarser than the step's level never makes it
    coarser.
    """
    carried = {k for loc in record_locations.values() for k, v in loc.items() if v is not None}
    deeper = [k for k in schema_keys if k in carried or k in run_keys]
    return deeper if set(deeper) > set(run_keys) else list(run_keys)


def _at_saved_keys(db, vs: VariableStatus, step: "_Step", keys: list[str], location_filter) -> list[LocationStatus]:
    """*vs*'s locations with every run location the step SAVED at listed per
    saved location, planned by THE rule (:func:`planned_locations`, so key
    roles and planning groups apply across all of ``_schema``): a record
    there keeps the run location's state, an exclusion makes it ⊘, else it is
    ∅ missing (other data has the location; this step saved nothing there).

    The user's case (2026-12-06): GaitRite loaded per session saves trials
    1-10; RawEMG then adds trial 11, so LoadedGAITRite reads ∅ at trial 11
    until it is excluded as missing on purpose. Run locations not saved at
    (not run, failed, missing input, excluded) stay one location each.
    """
    from scidb.store.exclusions import governing_exclusions
    from scidb.store.unrecorded import partial_keys

    variable = vs.variable
    schema_keys = list(db.dataset_schema_keys)
    saved = vs.saved_keys
    try:
        planned = planned_locations(
            db, saved, variables=[variable], own=_own_values(db, variable, saved)
        )
    except ValueError as e:
        vs.notes.append(f"{variable}'s saved locations were not checked: {e}")
        Log.warn(f"[status] {step.fn_name} -> {variable}: {e}")
        return vs.locations
    if location_filter is not None:
        planned = [p for p in planned if location_filter.matches(p)]
    partial = set(partial_keys(db, [variable], saved).get(variable, ()))
    deeper = [k for k in saved if k not in keys]

    under: dict[tuple, list[dict]] = {}
    for p in planned:
        under.setdefault(_loc_key(p, keys), []).append(p)

    out: list[LocationStatus] = []
    n = {PRESENT: 0, MISSING: 0, EXCLUDED: 0}
    first_missing: list[dict] = []
    for run_loc in vs.locations:
        if not run_loc.record_ids or run_loc.state == EXCLUDED:
            out.append(run_loc)
            continue
        groups: dict[tuple, list[str]] = {}
        for rid in run_loc.record_ids:
            proj = _project(vs.record_locations.get(rid, {}), saved, partial)
            groups.setdefault(proj if proj is not None else _loc_key(run_loc.location, saved), []).append(rid)
        # Planned saved locations under this run location, then any record
        # location the rule did not plan. A not-recorded (blank) saved key is
        # kept only where a shown record sits: another variant's coarse
        # record must not make a "—" gap.
        cands = [
            p for p in under.get(_loc_key(run_loc.location, keys), [])
            if all(p.get(k) is not None for k in deeper) or _loc_key(p, saved) in groups
        ]
        seen = {_loc_key(p, saved) for p in cands}
        cands += [
            {k: v for k, v in zip(saved, proj) if v is not _ALL}
            for proj in groups if proj not in seen
        ]
        exclusions = governing_exclusions(cands, schema_keys, db, outputs=[variable], inputs=step.inputs)
        for loc, excl in zip(cands, exclusions):
            rids = groups.get(_loc_key(loc, saved), [])
            if excl is not None:
                n[EXCLUDED] += 1
                out.append(LocationStatus(
                    location=loc, state=EXCLUDED, record_ids=rids,
                    detail=excl.describe(variable), exclusion=excl.to_dict(variable),
                ))
            elif rids:
                n[PRESENT] += 1
                out.append(replace(run_loc, location=loc, record_ids=rids))
            else:
                n[MISSING] += 1
                if len(first_missing) < 5:
                    first_missing.append(loc)
                at = ", ".join(f"{k}={run_loc.location[k]}" for k in keys if run_loc.location.get(k) is not None)
                here = ", ".join(f"{k}={loc.get(k)}" for k in deeper)
                out.append(LocationStatus(
                    location=loc, state=MISSING,
                    detail=(
                        f"{step.fn_name} saved {variable} at {at or 'the dataset'} but not at {here}, "
                        f"which other data has. Exclude it here if that is expected."
                    ),
                ))
    Log.info(
        f"[status] {step.fn_name} -> {variable}: saved per {deeper} below {keys}; "
        f"{n[PRESENT]} present, {n[MISSING]} missing, {n[EXCLUDED]} excluded saved location(s)"
    )
    if first_missing:
        Log.debug(f"[status] {variable}: first missing saved location(s): {first_missing}")
    return out


def _merge_locations(outputs: list[VariableStatus]) -> dict[tuple, LocationStatus]:
    """One state per location over every output: the worst wins."""
    merged: dict[tuple, LocationStatus] = {}
    for vs in outputs:
        for loc in vs.locations:
            key = tuple(sorted(loc.location.items()))
            prev = merged.get(key)
            if prev is None or _SEVERITY[loc.state] > _SEVERITY[prev.state]:
                merged[key] = loc
    return merged


def verdict_of(
    fn_name: str,
    outputs: list[VariableStatus],
    *,
    cancelled: bool = False,
    stopped: bool = False,
    ever_ran: bool = True,
) -> StepVerdict:
    """THE verdict rule over some outputs' location states.

    *ever_ran* is the step's history anywhere, so it cannot say "done here":
    with nothing to count, only locations left out on purpose (excluded,
    filtered, or left out by an earlier step) mean nothing needs running."""
    v = StepVerdict(function_name=fn_name, word=NOT_COMPLETE, outputs=outputs)
    if not outputs or not all(o.resolved for o in outputs):
        v.reasons = [Reason(NOT_RUN, None)]
        v.needs_running = True
        for o in outputs:
            v.notes.extend(o.notes)
        return v
    merged = _merge_locations(outputs)
    never_here = False
    counts = {s: 0 for s in STATES}
    where: dict[str, list[dict]] = {}
    by: dict[str, int] = {CODE_CHANGED: 0, INPUTS_CHANGED: 0}
    for loc in merged.values():
        counts[loc.state] += 1
        if loc.state == OUTDATED and loc.outdated_by:
            by[loc.outdated_by] += 1
            where.setdefault(loc.outdated_by, []).append(loc.location)
        else:
            where.setdefault(loc.state, []).append(loc.location)
    v.state_counts = {s: n for s, n in counts.items() if n}
    v.failed_by = dict(Counter(loc.blame for loc in merged.values() if loc.state == FAILED))
    v.new = counts[NEW]
    v.excluded = counts[EXCLUDED]
    v.present = counts[PRESENT]
    v.counted = len(merged) - counts[EXCLUDED] - counts[NEW]
    raw = {
        CANCELLED: 1 if cancelled else 0,
        STOPPED: 1 if stopped and not cancelled else 0,
        FAILED: counts[FAILED],
        MISSING: counts[MISSING],
        MISSING_INPUT: counts[MISSING_INPUT],
        NOT_RUN: counts[NOT_RUN],
        CODE_CHANGED: by[CODE_CHANGED],
        INPUTS_CHANGED: by[INPUTS_CHANGED],
    }
    v.reasons = [
        Reason(kind, raw[kind], where.get(kind, [])[:20], v.failed_by if kind == FAILED else {}) for kind in REASON_ORDER if raw[kind]
    ]
    if v.counted == 0 and not v.reasons:
        # Nothing to count: never "0 of 0 succeeded".
        v.reasons = [Reason(NOT_RUN, v.new or None, where.get(NEW, [])[:20])]
        never_here = not counts[EXCLUDED] and not any(o.nothing_owed for o in outputs)
        if never_here:
            Log.info(f"[status] {fn_name}: nothing to count here: not run (needs_running=True)")
    if not v.reasons:
        v.word = SUCCEEDED
    v.needs_running = bool(
        counts[FAILED] or counts[NOT_RUN] or counts[NEW] or counts[OUTDATED]
        or not ever_ran or never_here
    )
    return v


def step_status(
    db: "DatabaseManager | None",
    fn,
    outputs=None,
    *,
    call_id: "str | Collection[str] | None" = None,
    fn_registry: dict | None = None,
    inputs: dict | None = None,
    level: Any = None,
    locations: Any = None,
    variant: dict | None = None,
) -> StepVerdict:
    """The verdict of one step (a function, optionally one call site), with
    every output's location states.

    Args:
        fn: the function (callable: its current source decides "code
            changed") or its name (looked up in *fn_registry*; without it,
            a code edit cannot be seen and only re-saved inputs read ↻).
        outputs: output variable classes or names; default the recorded ones.
        call_id: restrict to one call site, or to several (one canvas node's
            own runs). None pools every use of the function; an EMPTY
            collection is an instance that has never run, whatever other
            instances of the function saved to the same output.
        inputs: the step's inputs as ``for_each`` takes them: the intent of
            a never-run node (its input types and PathInputs give the level).
        level: a stated iteration level (``SchemaLevel.from_stated`` shape).
        locations: a ``locations=`` selection; the verdict is scoped to it,
            and says how many expected locations it leaves out.
        variant: a variant selection (a card's ``selection``, or a
            branch-params pin) to judge one variant's records.
    """
    if db is None:
        from scidb.store.database import get_database

        db = get_database()
    t_all = time.perf_counter()
    timings: dict[str, float] = {}
    t0 = time.perf_counter()
    step = _resolve_step(db, fn, outputs, call_id, fn_registry, inputs, level)
    timings["resolve"] = time.perf_counter() - t0
    flt = None
    # The key scope the caller is in (a tab stated `task = ROM`) narrows the
    # verdict like a locations= selection does (key_scope.with_scope).
    from scidb.store import key_scope

    from scidb.provenance.mixed import notes_of
    from scifor.locations import LocationFilter

    has_selection = not LocationFilter.of(locations).is_empty()
    tab = LocationFilter.of(key_scope.with_scope(None))
    within = tab if has_selection else None
    locations = key_scope.with_scope(locations)
    if locations is not None:
        flt = LocationFilter.of(locations)
        if flt.is_empty():
            flt = None
        elif key_scope.current():
            Log.info(f"[status] {step.fn_name}: counted within {key_scope.describe(key_scope.current())}")
    from scidb.provenance.query import current_record_snapshot

    with current_record_snapshot(db._duck):  # shared by the outputs; a canvas build shares it wider
        outs = [
            variable_status(
                db, step, name, variant=variant, location_filter=flt, within=within, timings=timings
            )
            for name in step.outputs
        ]
    if not outs:
        outs = [VariableStatus(variable="", function_name=step.fn_name, keys=[], resolved=False,
                               notes=[f"{step.fn_name}: no output variable to judge"])]
    v = verdict_of(step.fn_name, outs, ever_ran=step.ever_ran)
    # Here, not in verdict_of: a stored run (run_verdict) holds the tab's scope
    # merged into its selection, so it cannot tell which of them left one out.
    v.not_selected = len({_loc_key(loc, o.keys) for o in outs for loc in o.not_selected})
    v.mixed = _mixed(db, step, tab)
    v.notes.extend(notes_of(v.mixed))
    v.level = step.level
    v.level_rule = step.level_rule
    v.inputs = list(step.inputs)
    v.notes.extend(n for n in step.notes if n not in v.notes)
    # Each output's own notes (the planning-keys warnings: a group mixing
    # blank and named values, data at an excluded location) belong on the
    # step too; verdict_of only carried them for an unresolved output.
    for o in outs:
        v.notes.extend(n for n in o.notes if n not in v.notes)
    Log.info(
        f"[status] {step.fn_name} call_id={_sites_text(step.call_ids)}: {v.status_line()} "
        f"(needs_running={v.needs_running})"
    )
    Log.timings(
        f"step_status({step.fn_name})",
        timings,
        extra=f"{sum(len(o.locations) for o in outs)} location(s), {len(step.inputs)} input(s)",
        total=time.perf_counter() - t_all,
    )
    return v


def _mixed(db, step: _Step, tab) -> list:
    """The mixed places *step* saved part of, inside the caller's tab. Its own
    selection does not narrow them: what it saved elsewhere is still there."""
    from scidb.provenance.mixed import mixed_saves

    return [
        m
        for name in step.outputs
        for m in mixed_saves(db, name)
        if step.fn_name in m.saved
        and (step.invocation_ids is None or m.invocation_ids & step.invocation_ids)
        and (tab.is_empty() or tab.matches(m.location))
    ]


def run_verdict(db: "DatabaseManager", run_id: str, fn_registry: dict | None = None) -> StepVerdict:
    """The verdict of one stored run: its step's states over the run's
    ``locations=``, plus ⏸ cancelled / stopped."""
    from scidb.provenance.run_summary import run_summary

    summary = run_summary(db._duck, run_id)
    if summary is None:
        raise ValueError(f"No stored run {run_id!r}")
    base = step_status(
        db,
        summary.function_name,
        outputs=list(summary.output_types) or None,
        fn_registry=fn_registry,
        locations=(summary.settings or {}).get("locations"),
    )
    v = verdict_of(
        summary.function_name, base.outputs,
        cancelled=summary.cancelled, stopped=summary.stopped,
    )
    v.level, v.level_rule, v.notes, v.run_id = base.level, base.level_rule, base.notes, run_id
    return v


def _add_data_saved_elsewhere(db, vs: VariableStatus, step: "_Step") -> None:
    """Put the data *step* did not save (``vs.other_records``) at its
    locations in *vs*, in place.

    The question here is "where is there data?", not "what must this step
    run?": a load returns another function's data and hand saves too, so
    their locations are never "not run". *step*'s own records win where it
    has any; an exclusion stays ⊘; a location where *step* failed stays ✕ and
    gains the records, as it does with an older record of its own. A step
    that runs above where the other data is saved (``distribute``) has one
    location for all of it: that becomes one per saved location.
    """
    from scidb.store.exclusions import governing_exclusions

    if not vs.other_records or not vs.resolved:
        return
    saved = list(vs.saved_keys or vs.keys)
    schema_keys = list(db.dataset_schema_keys)

    def by_hand(rids: list[str]) -> bool:
        return any(vs.other_records[r][0] is None for r in rids)

    def described(rids: list[str]) -> str:
        fns = sorted({vs.other_records[r][0] for r in rids} - {None})
        who = [*fns, *(["hand"] if by_hand(rids) else [])]
        return f"saved by {' and '.join(who)}, not checked against {step.fn_name}"

    # {the keys a location names: {its values there: record ids}}, built once
    # per distinct set of keys (one or two in practice).
    indexes: dict[tuple, dict[tuple, list[str]]] = {}

    def under(loc: dict) -> list[str]:
        named = tuple(loc)
        if named not in indexes:
            index = indexes[named] = {}
            for rid, (_who, at) in vs.other_records.items():
                index.setdefault(tuple(at.get(k) for k in named), []).append(rid)
        return indexes[named].get(tuple(loc.values()), [])

    out: list[LocationStatus] = []
    placed: set[str] = set()
    known: set[str] = set()

    def add(rids: list[str]) -> None:
        """One location per place *rids* are saved at, unless excluded."""
        groups: dict[tuple, list[str]] = {}
        for rid in rids:
            at = vs.other_records[rid][1]
            groups.setdefault(tuple(at.get(k) for k in saved), []).append(rid)
        locs = [dict(zip(saved, values)) for values in groups]
        exclusions = governing_exclusions(locs, schema_keys, db, outputs=[vs.variable], inputs=step.inputs)
        for loc, excl, here in zip(locs, exclusions, groups.values()):
            placed.update(here)
            if excl is not None:
                out.append(LocationStatus(
                    location=loc, state=EXCLUDED, record_ids=here,
                    detail=excl.describe(vs.variable), exclusion=excl.to_dict(vs.variable),
                ))
                continue
            out.append(LocationStatus(location=loc, state=PRESENT, record_ids=here, detail=described(here)))
            vs.unchecked += by_hand(here)

    for loc in vs.locations:
        rids = under(loc.location)
        known.update(rids)
        if loc.record_ids or loc.state == EXCLUDED or not rids:
            out.append(loc)
        elif loc.state == FAILED:
            placed.update(rids)
            out.append(replace(loc, record_ids=rids, detail=f"{loc.detail} (data {described(rids)}, is here)"))
        else:
            add(rids)
    # Data at a location the plan does not name is still data.
    add([rid for rid in vs.other_records if rid not in known])
    vs.locations = out
    vs.record_locations = {**vs.record_locations, **{r: vs.other_records[r][1] for r in placed}}
    if placed:
        n_by = Counter(vs.other_records[r][0] or "by hand" for r in placed)
        n_locs = sum(1 for loc in out if placed.intersection(loc.record_ids))
        Log.info(
            f"[status] {vs.variable}: {n_locs} location(s) hold data {step.fn_name} did not save "
            f"({', '.join(f'{who}: {n}' for who, n in sorted(n_by.items()))})"
        )


def location_status(
    db: "DatabaseManager",
    variable,
    *,
    variant: dict | None = None,
    fn_registry: dict | None = None,
    location_filter: Any = None,
) -> VariableStatus:
    """One variable's planned locations and states, as its producing step
    writes it (the data view's column). A variable no step produces (raw,
    manual) is judged at the keys its records carry: present or not, never
    "not run"-with-a-function. Data another function or a hand save put there
    is present too (:func:`_add_data_saved_elsewhere`).

    *location_filter* (a ``scifor.LocationFilter``, e.g. the tab's key scope):
    only the locations it matches, whoever saved there."""
    if location_filter is not None and location_filter.is_empty():
        location_filter = None
    name = getattr(variable, "__name__", variable)
    producers = _producers(db._duck, name)
    if producers:
        fn_name = producers[0]
        step = _resolve_step(db, fn_name, [name], None, fn_registry, None, None)
        vs = variable_status(db, step, name, variant=variant, location_filter=location_filter)
        if location_filter is not None:
            vs.other_records = {
                rid: other for rid, other in vs.other_records.items()
                if location_filter.matches({k: v for k, v in other[1].items() if v is not None})
            }
        _add_data_saved_elsewhere(db, vs, step)
        if len(producers) > 1:
            vs.notes.append(
                f"{name} is written by {len(producers)} functions ({', '.join(producers)}); "
                f"judged as {fn_name} writes it (the newest)"
            )
        return vs
    return _raw_status(db, name, location_filter)


def _producers(duck, variable: str) -> list[str]:
    """Functions that wrote *variable*, newest save first."""
    rows = duck.fetchall(
        "SELECT inv.function_name, MAX(rs.timestamp) AS ts FROM _invocation inv "
        "JOIN _invocation_output io ON io.invocation_id = inv.invocation_id "
        "JOIN _record r ON r.record_id = io.output_record_id "
        "JOIN _record_save rs ON rs.record_id = r.record_id "
        "WHERE r.type = ? AND inv.function_hash <> '' AND inv.function_name <> '__save__' "
        "GROUP BY inv.function_name ORDER BY ts DESC",
        [variable],
    )
    return [r[0] for r in rows]


def _raw_status(db, name: str, location_filter: Any = None) -> VariableStatus:
    from scidb.store.exclusions import governing_exclusions

    schema_keys = list(db.dataset_schema_keys)
    records = _records_by_location(db, name)
    keys = [k for k in schema_keys if any(loc.get(k) is not None for loc in records.values())]
    vs = VariableStatus(variable=name, function_name=None, keys=keys, record_locations=records, saved_keys=list(keys))
    vs.notes.append(f"{name} is not made by a step (raw or saved by hand): nothing was checked")
    if not records:
        vs.resolved = False
        return vs
    from scidb.store.unrecorded import partial_keys

    planned = planned_locations(db, keys, variables=[name], own=_own_values(db, name, keys))
    if location_filter is not None:
        planned = [p for p in planned if location_filter.matches(p)]
    partial = set(partial_keys(db, [name], keys).get(name, ()))
    at_loc: dict[tuple, list[str]] = {}
    for rid, loc in records.items():
        proj = _project(loc, keys, partial)
        if proj is not None:
            at_loc.setdefault(proj, []).append(rid)
    for loc, excl in zip(planned, governing_exclusions(planned, schema_keys, db, outputs=[name])):
        rids = at_loc.get(_loc_key(loc, keys), [])
        if excl is not None:
            vs.locations.append(LocationStatus(loc, EXCLUDED, excl.describe(name), rids,
                                               exclusion=excl.to_dict(name)))
        elif rids:
            vs.locations.append(LocationStatus(loc, PRESENT, "not checked (saved outside a run)", rids))
            vs.unchecked += 1
        else:
            vs.locations.append(LocationStatus(loc, NOT_RUN, f"no {name} here"))
    return vs
