"""Why a run had the combinations it had: the **narrowing trail**.

``scidb.for_each`` builds its combinations in steps (docs/claude/run-report.md,
"Zero combinations"): each key gets its values from the caller, the key scope,
the database or the files on disk, then steps remove combinations. The run's
preparation fills one :class:`Narrowing` as it goes: a few numbers it has
computed anyway. The ``RunRecorder`` stores it in ``_run_summary.notes``
(``"narrowing"``), and :func:`explain_zero` is THE wording of why nothing ran.
The log, the console and the run report all show its lines.

The looking-up (which values the database does have) happens only when a
step leaves nothing, so a run that has combinations pays for
none of it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from scidb.model.log import Log

CALLER = "caller"
SCOPE = "scope"
DATABASE = "database"
DISK = "disk"

#: Step ids, in the order a run applies them.
DISCOVERY = "discovery"
EXISTING = "existing"
EXCLUSIONS = "exclusions"
INPUTS = "inputs"
SELECTION = "selection"

_SOURCE_TEXT = {
    CALLER: "given by the call",
    SCOPE: "from the tab's scope",
    DATABASE: "from the database",
    DISK: "from the files on disk",
}

#: Values and combinations kept (and shown) per list; the rest is "+N more".
SHOWN_MAX = 6
_VALUE_CHARS = 80
#: A path template or a list of input names needs more room than one value.
_DETAIL_CHARS = 300


def _short(value: Any, limit: int = _VALUE_CHARS) -> str:
    text = "(not recorded)" if value is None else str(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _sample(values) -> dict:
    values = list(values)
    return {"count": len(values), "shown": [_short(v) for v in values[:SHOWN_MAX]]}


def _combo_text(combo: dict) -> str:
    return ", ".join(f"{k}={_short(v)}" for k, v in combo.items() if not str(k).startswith("__"))


@dataclass
class Narrowing:
    """One run's trail, filled by ``scidb.run.foreach_prepare``."""

    level: list[str] = field(default_factory=list)
    keys: list[dict] = field(default_factory=list)
    steps: list[dict] = field(default_factory=list)
    #: Keys none of whose values are in the database (zero case only).
    missing: list[dict] = field(default_factory=list)
    #: Combinations handed to the loop, up-to-date ones included; None until
    #: the preparation finished.
    prepared: int | None = None
    #: ``(outcome, location, reason)`` per combination that never started, and
    #: per excluded row below the level (``scidb.provenance.outcomes``' words).
    #: The recorder writes them to ``_run_outcome``; not part of the notes.
    left_out: list[tuple[str, dict, str]] = field(default_factory=list)
    #: Every combination the run was expected to cover
    #: (``scidb.provenance.run_coverage``); None until known.
    expected: "list[dict] | None" = None
    #: ``{key: values}`` the call or the tab's scope narrowed the run to.
    wanted: dict[str, list[str]] = field(default_factory=dict)
    #: ``{location, count}`` per combination whose every finer location is
    #: excluded (``run_coverage.note_all_excluded``).
    all_excluded: list[dict] = field(default_factory=list)

    #: ``(location, steps)`` per combination not run because an earlier step's
    #: selection leaves it out and its input has no data (``left_out``): not
    #: part of ``expected``.
    left_out_before: "list[tuple[dict, tuple[str, ...]]]" = field(default_factory=list)

    def set_keys(self, iterables: dict, sources: dict[str, str]) -> None:
        self.level = list(iterables)
        self.keys = [
            {"key": k, "source": sources.get(k, CALLER), **_sample(v)}
            for k, v in iterables.items()
        ]

    def step(self, name: str, before: "int | None", after: int, *, combos=(), detail: str = "") -> None:
        """One step that removed combinations. A step that removed nothing is
        not recorded; *combos* are kept as examples only when none are left."""
        if before is not None and before == after:
            return
        entry: dict = {"step": name, "before": before, "after": after}
        if detail:
            entry["detail"] = _short(detail, _DETAIL_CHARS)
        if not after and combos:
            entry["examples"] = [_combo_text(c) for c in combos[:SHOWN_MAX]]
        self.steps.append(entry)

    def find_missing(self, iterables: dict, schema_keys, values_of) -> None:
        """The keys whose every tried value is absent from the database.
        *values_of(key)*: the database's values, in THE level order."""
        for key in schema_keys:
            tried = [v for v in iterables.get(key) or [] if v is not None]
            if not tried:
                continue
            has = [str(v) for v in values_of(key)]
            if not {str(v) for v in tried} & set(has):
                self.missing.append({"key": key, "has": _sample(has)})

    def leave_out(self, outcome: str, combo: dict, reason: str) -> None:
        """One combination (or, below the level, one row) left out, and why."""
        self.left_out.append((outcome, dict(combo), reason))

    def loop_ran(self, total: int) -> None:
        """The loop's own count. Its one filter is the location selection."""
        if total == 0 and self.prepared:
            self.step(SELECTION, self.prepared, 0)

    def to_dict(self) -> dict:
        return {
            "level": self.level, "keys": self.keys, "steps": self.steps, "missing": self.missing,
        }

    def log_keys(self, fn_name: str) -> None:
        keys = ", ".join(f"{k['key']}={k['count']} ({k['source']})" for k in self.keys)
        steps = ", ".join(f"{s['step']} {s['before']}->{s['after']}" for s in self.steps)
        Log.debug(f"[narrowing] {fn_name}: keys: {keys or 'none'}; steps: {steps or 'none'}")


def _listed(sample: dict) -> str:
    more = sample["count"] - len(sample["shown"])
    return ", ".join(sample["shown"]) + (f", +{more} more" if more > 0 else "")


def _key_line(entry: dict, missing: "dict | None") -> str:
    key, source = entry["key"], entry["source"]
    if not entry["count"]:
        if source == SCOPE:
            return f"{key}: no value left. None of the call's values are in the tab's scope."
        if source == CALLER:
            return f"{key}: the call gives no values."
        return f"{key}: no values. The database has none, and no files on disk supply any."
    line = f"{key}: {_listed(entry)} ({_SOURCE_TEXT[source]})."
    if missing is None:
        return line
    what = f"{key} = {entry['shown'][0]}" if entry["count"] == 1 else f"any of these {key} values"
    line += f" The database has no data at {what}."
    has = missing["has"]
    return line + (f" It has {_listed(has)}." if has["count"] else f" It has no {key} values at all.")


def _step_line(entry: dict, *, single_cause: bool) -> str:
    name, before = entry["step"], entry["before"]
    detail = entry.get("detail") or ""
    if name == DISCOVERY:
        return f"No file on disk matches the path template {detail}."
    count = f"{before} combination{'' if before == 1 else 's'}"
    change = f"({before} → {entry['after']})"
    all_gone = not entry["after"]
    if name == EXISTING:
        were = "was" if before == 1 else "were"
        kept = "none has" if all_gone else f"only {entry['after']} of them have"
        text = f"{count} {were} built; {kept} any saved data {change}."
        if all_gone and not single_cause:
            text += " No single key is to blame: the values exist, but not together."
    elif name == EXCLUSIONS:
        text = f"Exclusions removed {'all' if all_gone else 'some'} of the {count} left {change}."
    elif name == INPUTS:
        none = "The 1 combination left has no" if before == 1 else f"None of the {count} left has"
        text = f"{none} input data to run on {change}. {detail}".rstrip()
    else:
        text = (
            f"The location selection (locations=, or the tab's scope) removed all of the "
            f"{count} left {change}."
        )
    examples = entry.get("examples") or []
    if examples and not (name in (EXISTING, INPUTS) and single_cause):
        more = before - len(examples)
        text += " Tried: " + "; ".join(examples) + (f"; +{more} more" if more > 0 else "") + "."
    return text


def zero_is_explained(trail: dict) -> bool:
    """Whether a recorded step or an empty key accounts for the zero."""
    return any(not s["after"] for s in trail.get("steps") or []) or any(
        not k["count"] for k in trail.get("keys") or []
    )


def explain_zero(trail: dict) -> list[str]:
    """Why a run had zero combinations: a headline, then one line per fact.
    *trail* is :meth:`Narrowing.to_dict`, fresh or read back from the row."""
    missing = {m["key"]: m for m in trail.get("missing") or []}
    level = trail.get("level") or []
    lines = ["Nothing ran: 0 combinations."]
    lines.append(f"Level: {', '.join(level)}." if level else "Level: one call over the whole dataset.")
    lines += [_key_line(k, missing.get(k["key"])) for k in trail.get("keys") or []]
    lines += [_step_line(s, single_cause=bool(missing)) for s in trail.get("steps") or []]
    if not zero_is_explained(trail):
        lines.append("No step SciStack records removed the combinations (see scistack-debug.log).")
    return lines


def zero_text(trail: dict) -> str:
    """:func:`explain_zero` as one text: the headline, then a bullet per line."""
    head, *rest = explain_zero(trail)
    return "\n".join([head, *(f"- {line}" for line in rest)])


def log_zero(fn_name: str, trail: dict) -> None:
    """Say it: the log, the console, and (through the log) the GUI's run
    console. WARN when no recorded step accounts for the zero: that is a step
    this module does not know yet."""
    emit = Log.info if zero_is_explained(trail) else Log.warn
    emit(f"[narrowing] {fn_name}: {zero_text(trail)}")
