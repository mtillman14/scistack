"""Several steps read as one: what the end results of a group of steps (a GUI
submodule) look like, and which step inside to look at first.

THE rule (user decisions 2026-12-26, .claude/plan-submodule-step-view.md):
one record of an end result takes the WORST state of any step in the group
that leads to it, at the same place. The step in that state is the record's
cause; of several equally bad, the furthest upstream.

* "Worst" is the coverage bar's four colours: failed, then not there yet, then
  outdated, then up to date (:data:`_RANK`).
* The walk goes past steps that are up to date: a step can be fine while one
  above it failed on its last run and left its older result behind.
* "At the same place": the keys both have. A step per subject between two
  steps per trial widens the place to the whole subject, as its result does.
* Missing data and an input that is not there count only for a record that is
  itself not there. A loader with no file here explains a missing result, never
  a failed or outdated one.
* An excluded place is not looked at, nor past.
* Causes outside the group are not looked for; the record's own sentence names
  the variable (``changed_inputs``).

Works on verdicts already made (``status.step_status``): no query of its own.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace

from scidb.model.log import Log
from scidb.provenance import status as st

#: How bad a state is: the coverage bar's colours, worst last.
_RANK = {
    st.EXCLUDED: 0, st.PRESENT: 0, st.OUTDATED: 1,
    st.NEW: 2, st.NOT_RUN: 2, st.MISSING: 2, st.MISSING_INPUT: 2, st.FAILED: 3,
}
_LACKING = frozenset({st.MISSING, st.MISSING_INPUT})
_NOT_THERE = frozenset({*_LACKING, st.NOT_RUN, st.NEW})


@dataclass
class Member:
    """One step of the group. *ref*: the caller's own id for it (a canvas node
    id). *label*: what to call it on screen."""

    ref: str
    label: str
    verdict: st.StepVerdict


@dataclass
class Cause:
    """Where one record's state comes from."""

    member: Member
    location: st.LocationStatus
    #: The record as shown. Held so that its ``id``, which
    #: :attr:`GroupStatus.causes` is keyed by, is never given to another.
    shown: st.LocationStatus

    def to_dict(self) -> dict:
        return {
            "ref": self.member.ref, "label": self.member.label,
            "state": self.location.state, "glyph": self.location.glyph,
        }


@dataclass
class GroupStatus:
    """The group's end results as one verdict, and the steps to look at."""

    verdict: st.StepVerdict
    #: Every variable made inside, each place in its worst state.
    variables: dict[str, st.VariableStatus]
    #: The variables that leave the group.
    outputs: list[str]
    #: The steps to look at, those that need running first, then the worst: ``[{ref, label, state, text}]``.
    starts_at: list[dict]
    #: The steps to run, in the order to run them: ``[{ref, label}]``.
    to_run: list[dict]
    causes: dict[int, Cause] = field(default_factory=dict)

    def cause_of(self, location: st.LocationStatus) -> "Cause | None":
        """The step behind one of :attr:`variables`' bad places."""
        return self.causes.get(id(location))

    def to_dict(self) -> dict:
        return {
            "state_counts": dict(self.verdict.state_counts),
            "coverage_text": self.verdict.coverage_text(),
            "counted": self.verdict.counted,
            "standing": self.verdict.standing() if self.verdict.outputs else [],
            "starts_at": self.starts_at,
            "to_run": self.to_run,
        }


class _Walk:
    """The walk upstream, each (step, variable, place) answered once."""

    def __init__(self, members: Sequence[Member]) -> None:
        self.members = members
        self.makers: dict[str, list[tuple[int, st.VariableStatus]]] = {}
        for i, m in enumerate(members):
            for vs in m.verdict.outputs:
                if vs.variable:
                    self.makers.setdefault(vs.variable, []).append((i, vs))
        self._index: dict = {}
        self._memo: dict = {}
        self._open: set = set()

    def _at(self, i: int, vs: st.VariableStatus, place: dict) -> list:
        """*vs*'s places that agree with *place* on every key both have."""
        out = []
        if (i, vs.variable) not in self._index:
            self._index[i, vs.variable] = _by_shape(vs)
        for keys, locs in self._index[i, vs.variable].items():
            shared = tuple(k for k in keys if k in place)
            index = self._index.get((i, vs.variable, keys, shared))
            if index is None:
                index = {}
                for loc in locs:
                    index.setdefault(tuple(str(loc.location[k]) for k in shared), []).append(loc)
                self._index[i, vs.variable, keys, shared] = index
            out += index.get(tuple(str(place[k]) for k in shared), ())
        return out

    def above(self, i: int, place: dict, lacking: bool) -> "tuple | None":
        """The worst place of any step above step *i*, as ``((rank, distance,
        -order), step, location)``; None when all is well."""
        made = {vs.variable for vs in self.members[i].verdict.outputs}
        best = None
        for name in self.members[i].verdict.inputs:
            if name in made:
                continue
            for j, vs in self.makers.get(name, ()):
                if j == i:
                    continue
                here = self._at(j, vs, place)
                found = [self.worst(j, loc, lacking) for loc in here] or [self.above(j, place, lacking)]
                if lacking and not vs.resolved and not here:  # never ran
                    never = st.LocationStatus(location=dict(place), state=st.NOT_RUN, detail="never ran")
                    found.append(((_RANK[st.NOT_RUN], 0, -j), j, never))
                for one in found:
                    if one is not None:
                        (rank, distance, order), step, loc = one
                        one = ((rank, distance + 1, order), step, loc)
                        if best is None or one[0] > best[0]:
                            best = one
        return best

    def worst(self, i: int, loc: st.LocationStatus, lacking: bool) -> "tuple | None":
        """The worst of step *i* at *loc* and of every step above it there."""
        if loc.state == st.EXCLUDED:
            return None
        key = (i, id(loc), lacking)
        if key in self._memo:
            return self._memo[key]
        if key in self._open:  # a loop of steps: this way adds nothing
            return None
        self._open.add(key)
        best = self.above(i, loc.location, lacking)
        self._open.discard(key)
        rank = 0 if loc.state in _LACKING and not lacking else _RANK[loc.state]
        if rank and (best is None or (rank, 0, -i) > best[0]):
            best = ((rank, 0, -i), i, loc)
        self._memo[key] = best
        return best


def _by_shape(vs: st.VariableStatus) -> dict:
    out: dict[tuple, list] = {}
    for loc in vs.locations:
        out.setdefault(tuple(k for k, v in loc.location.items() if v is not None), []).append(loc)
    return out


def group_status(name: str, members: Iterable[Member], outputs: "Iterable[str] | None" = None) -> GroupStatus:
    """*members* in pipeline order. *outputs*: the variables that leave the
    group; none named = what is made inside and read by no step inside."""
    t0 = time.perf_counter()
    members = list(members)
    walk = _Walk(members)
    leaving = [v for v in dict.fromkeys(outputs or ()) if v in walk.makers]
    if not leaving:
        read = {x for m in members for x in m.verdict.inputs}
        leaving = [v for v in walk.makers if v not in read] or list(walk.makers)

    causes: dict[int, Cause] = {}
    variables: dict[str, st.VariableStatus] = {}
    first: dict[tuple[int, str], int] = {}  # (step, its state there) -> rank
    for variable, made in walk.makers.items():
        judged = []
        for i, vs in made:
            places = []
            for loc in vs.locations:
                found = walk.worst(i, loc, lacking=loc.state in _NOT_THERE)
                if found is None:
                    places.append(loc)
                    continue
                (rank, _d, _o), step, at = found
                shown = replace(loc, **_shown(loc, at, members[step], own=step == i))
                causes[id(shown)] = Cause(members[step], at, shown)
                places.append(shown)
                if variable in leaving or at.state not in _LACKING:
                    first[step, at.state] = max(first.get((step, at.state), 0), rank)
            judged.append(replace(vs, locations=places))
        variables[variable] = _one_column(judged)

    for i, m in enumerate(members):  # a step that never ran has no place to be bad at
        if m.verdict.needs_running and not any(step == i for step, _s in first) and not any(
            vs.locations for vs in m.verdict.outputs
        ):
            first[i, st.NOT_RUN] = _RANK[st.NOT_RUN]

    judged = [variables[v] for v in leaving if variables[v].resolved]
    verdict = st.verdict_of(name, judged)
    verdict.needs_running = any(m.verdict.needs_running for m in members)
    group = GroupStatus(
        verdict=verdict, variables=variables, outputs=leaving, causes=causes,
        starts_at=[
            {"ref": members[i].ref, "label": members[i].label, "state": state, "text": _why(members[i], state)}
            for (i, state), _rank in sorted(
                first.items(), key=lambda x: (not members[x[0][0]].verdict.needs_running, -x[1], x[0][0])
            )
        ],
        to_run=[{"ref": m.ref, "label": m.label} for m in members if m.verdict.needs_running],
    )
    Log.info(
        f"[step_group] {name}: {len(members)} step(s) -> {', '.join(leaving) or 'nothing'}: "
        f"{verdict.coverage_text() or 'nothing counted'}; starts at: "
        f"{', '.join(s['label'] + ' (' + s['text'] + ')' for s in group.starts_at) or 'nothing'}; "
        f"to run: {', '.join(s['label'] for s in group.to_run) or 'nothing'}; "
        f"{(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return group


def _shown(loc: st.LocationStatus, at: st.LocationStatus, member: Member, *, own: bool) -> dict:
    """The state and sentence of a record whose cause is *member* at *at*. Its
    own state stays when that is equally bad (↓ missing input is not renamed
    ∅ missing because the loader above says so)."""
    if own:
        return {}
    said = loc.detail or st.LABELS[loc.state]
    why = f"{at.glyph} {at.detail or st.LABELS[at.state]}"
    return {
        "state": loc.state if _RANK[loc.state] == _RANK[at.state] else at.state,
        "detail": f"Starts at {member.label}: {why}. Here: {loc.glyph} {said}",
    }


def _why(member: Member, state: str) -> str:
    """``✕ 18 failed``: the step's own sentence about its places in *state*."""
    parts = member.verdict.standing()
    return next((p["text"] for p in parts if p["state"] == state), f"{st.GLYPHS[state]} never ran")


def _one_column(made: list[st.VariableStatus]) -> st.VariableStatus:
    """One variable written by several steps: one status per place, the worst."""
    if len(made) == 1:
        return made[0]
    known = [vs for vs in made if vs.resolved] or made
    return replace(
        known[0],
        locations=list(st._merge_locations(known).values()),
        record_locations={r: at for vs in known for r, at in vs.record_locations.items()},
        saved_keys=max((vs.saved_keys or vs.keys for vs in known), key=len),
        notes=list(dict.fromkeys(n for vs in known for n in vs.notes)),
    )
